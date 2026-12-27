#include <Common/Geometry/ProjectionMethods.h>

#include <Common/Exception.h>
#include <Common/Geometry/ProjectionMath.h>

#include <cmath>
#include <limits>

/// The conic projections: Lambert conformal, Albers equal-area, equidistant, polyconic, and the oblique conic of Krovak.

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

/// Lambert conformal conic with one or two standard parallels: Snyder, chapter 15.
struct LambertConformalConic
{
    Float64 e = 0;
    Float64 k_0 = 1;
    Float64 n = 0;
    Float64 rho0 = 0;
    Float64 c = 0;
    bool sphere = false;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        Float64 rho = 0;
        if (std::fabs(std::fabs(phi) - HALF_PI) < EPS10)
        {
            /// The pole on the side of the apex is the apex; the other one is at infinity.
            if (phi * n <= 0)
                return false;
        }
        else
            rho = c * (sphere ? std::pow(std::tan(QUARTER_PI + 0.5 * phi), -n) : std::pow(isometricExp(phi, std::sin(phi), e), n));
        lam *= n;
        x = k_0 * (rho * std::sin(lam));
        y = k_0 * (rho0 - rho * std::cos(lam));
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        x /= k_0;
        y /= k_0;
        y = rho0 - y;
        Float64 rho = std::hypot(x, y);
        if (rho != 0)
        {
            if (n < 0)
            {
                rho = -rho;
                x = -x;
                y = -y;
            }
            if (sphere)
                phi = 2 * std::atan(std::pow(c / rho, 1 / n)) - HALF_PI;
            else
            {
                const Float64 ts = std::pow(rho / c, 1 / n);
                if (!std::isfinite(ts))
                    return false;
                phi = latitudeFromIsometricExp(ts, e);
            }
            lam = std::atan2(x, y) / n;
        }
        else
        {
            lam = 0;
            phi = n > 0 ? HALF_PI : -HALF_PI;
        }
        return true;
    }
};

/// Albers equal-area conic: Snyder, chapter 14.
struct AlbersEqualArea
{
    Float64 e = 0;
    Float64 es = 0;
    Float64 one_es = 1;
    Float64 qp = 2;
    Float64 ec = 0;
    Float64 n = 0;
    Float64 n2 = 0;
    Float64 c = 0;
    Float64 dd = 0;
    Float64 rho0 = 0;
    bool sphere = false;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        Float64 rho = c - (sphere ? n2 * std::sin(phi) : n * authalicQ(std::sin(phi), e, one_es));
        if (rho < 0)
            return false;
        rho = dd * std::sqrt(rho);
        lam *= n;
        x = rho * std::sin(lam);
        y = rho0 - rho * std::cos(lam);
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        y = rho0 - y;
        Float64 rho = std::hypot(x, y);
        if (rho != 0)
        {
            if (n < 0)
            {
                rho = -rho;
                x = -x;
                y = -y;
            }
            phi = rho / dd;
            if (sphere)
            {
                phi = (c - phi * phi) / n2;
                if (std::fabs(phi) <= 1)
                    phi = std::asin(phi);
                else
                    phi = phi < 0 ? -HALF_PI : HALF_PI;
            }
            else
            {
                const Float64 q = (c - phi * phi) / n;
                if (std::fabs(ec - std::fabs(q)) > 1e-7)
                {
                    const Float64 sin_beta = q / qp;
                    if (std::fabs(sin_beta) > 1)
                        return false;
                    phi = latitudeFromAuthalic(std::asin(sin_beta), es, e, one_es, qp);
                }
                else
                    phi = q < 0 ? -HALF_PI : HALF_PI;
            }
            lam = std::atan2(x, y) / n;
        }
        else
        {
            lam = 0;
            phi = n > 0 ? HALF_PI : -HALF_PI;
        }
        return true;
    }
};

/// Equidistant conic: Snyder, chapter 16.
struct EquidistantConic
{
    Float64 n = 0;
    Float64 c = 0;
    Float64 rho0 = 0;
    MeridianArc arc;
    bool sphere = false;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        const Float64 rho = c - (sphere ? phi : arc.length(phi));
        lam *= n;
        x = rho * std::sin(lam);
        y = rho0 - rho * std::cos(lam);
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        y = rho0 - y;
        Float64 rho = std::hypot(x, y);
        if (rho != 0)
        {
            if (n < 0)
            {
                rho = -rho;
                x = -x;
                y = -y;
            }
            phi = c - rho;
            if (!sphere)
                phi = arc.latitude(phi);
            lam = std::atan2(x, y) / n;
        }
        else
        {
            lam = 0;
            phi = n > 0 ? HALF_PI : -HALF_PI;
        }
        return true;
    }
};

/// American polyconic: Snyder, chapter 18.
struct Polyconic
{
    Float64 es = 0;
    Float64 one_es = 1;
    Float64 lat_0 = 0;
    Float64 ml0 = 0;
    MeridianArc arc;
    bool sphere = false;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        if (std::fabs(phi) <= 1e-10)
        {
            x = lam;
            y = sphere ? ml0 : -ml0;
            return true;
        }
        if (sphere)
        {
            const Float64 cot = 1 / std::tan(phi);
            const Float64 angle = lam * std::sin(phi);
            x = std::sin(angle) * cot;
            y = phi - lat_0 + cot * (1 - std::cos(angle));
            return true;
        }
        const Float64 sp = std::sin(phi);
        const Float64 cp = std::cos(phi);
        const Float64 ms = std::fabs(cp) > 1e-10 ? parallelRadius(sp, cp, es) / sp : 0;
        lam *= sp;
        x = ms * std::sin(lam);
        y = (arc.length(phi) - ml0) + ms * (1 - std::cos(lam));
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        if (sphere)
        {
            y = lat_0 + y;
            if (std::fabs(y) <= 1e-10)
            {
                lam = x;
                phi = 0;
                return true;
            }
            phi = y;
            const Float64 b = x * x + y * y;
            Float64 previous_correction = std::numeric_limits<Float64>::infinity();
            int i = 10;
            while (true)
            {
                const Float64 tp = std::tan(phi);
                const Float64 dphi = (y * (phi * tp + 1) - phi - 0.5 * (phi * phi + b) * tp) / ((phi - y) / tp - 1);
                phi -= dphi;
                const Float64 correction = std::fabs(dphi);
                if (!(correction > 1e-10))
                    break;
                /// Near a pole the correction is a rounding error divided by a small number, and it does not get
                /// below the limit: the iteration has converged when a correction that small does not decrease any more.
                if (correction < 1e-8 && correction >= previous_correction)
                    break;
                previous_correction = correction;
                --i;
                if (i == 0)
                    return false;
            }
            lam = std::asin(x * std::tan(phi)) / std::sin(phi);
            return std::isfinite(lam);
        }

        y += ml0;
        if (std::fabs(y) <= 1e-10)
        {
            lam = x;
            phi = 0;
            return true;
        }
        const Float64 r = y * y + x * x;
        phi = y;
        Float64 previous_correction = std::numeric_limits<Float64>::infinity();
        int i = 20;
        for (; i > 0; --i)
        {
            const Float64 sp = std::sin(phi);
            const Float64 cp = std::cos(phi);
            const Float64 s2ph = sp * cp;
            if (std::fabs(cp) < 1e-12)
                return false;
            Float64 mlp = std::sqrt(1 - es * sp * sp);
            const Float64 c = sp * mlp / cp;
            const Float64 ml = arc.length(phi);
            const Float64 mlb = ml * ml + r;
            mlp = one_es / (mlp * mlp * mlp);
            const Float64 dphi = (ml + ml + c * mlb - 2 * y * (c * ml + 1))
                / (es * s2ph * (mlb - 2 * y * ml) / c + 2 * (y - ml) * (c * mlp - 1 / s2ph) - mlp - mlp);
            phi += dphi;
            const Float64 correction = std::fabs(dphi);
            if (!(correction > 1e-12))
                break;
            /// As on the sphere: near a pole a correction that small is only rounding.
            if (correction < 1e-9 && correction >= previous_correction)
                break;
            previous_correction = correction;
        }
        if (i == 0)
            return false;
        const Float64 c = std::sin(phi);
        lam = std::asin(x * std::tan(phi) * std::sqrt(1 - es * c * c)) / std::sin(phi);
        return std::isfinite(lam);
    }
};

/// The oblique conformal conic projection of Krovak, of the Czech Republic and Slovakia.
struct Krovak
{
    /// The latitude of the pseudo standard parallel: 78 degrees 30 minutes.
    static constexpr Float64 s0 = 1.37008346281555;
    /// The latitude of the cartographic pole: 59 degrees 42 minutes 42.69689 seconds.
    static constexpr Float64 uq = 1.04216856380474;

    Float64 e = 0;
    Float64 alpha = 0;
    Float64 k = 0;
    Float64 n = 0;
    Float64 rho0 = 0;
    Float64 ad = 0;
    /// -1: the easting and the northing (negative in the Czech Republic and Slovakia); 1: the westing and the southing.
    Float64 czech = -1;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        const Float64 sin_phi = std::sin(phi);
        const Float64 gfi = std::pow((1 + e * sin_phi) / (1 - e * sin_phi), alpha * e / 2);
        const Float64 u = 2 * (std::atan(k * std::pow(std::tan(phi / 2 + QUARTER_PI), alpha) / gfi) - QUARTER_PI);
        const Float64 deltav = -lam * alpha;
        const Float64 s = std::asin(std::cos(ad) * std::sin(u) + std::sin(ad) * std::cos(u) * std::cos(deltav));
        const Float64 cos_s = std::cos(s);
        if (cos_s < 1e-12)
        {
            x = 0;
            y = 0;
            return true;
        }
        const Float64 d = std::asin(std::cos(u) * std::sin(deltav) / cos_s);
        const Float64 eps = n * d;
        const Float64 rho = rho0 * std::pow(std::tan(s0 / 2 + QUARTER_PI), n) / std::pow(std::tan(s / 2 + QUARTER_PI), n);
        y = rho * std::cos(eps) * czech;
        x = rho * std::sin(eps) * czech;
        return std::isfinite(x) && std::isfinite(y);
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        const Float64 southing = y * czech;
        const Float64 westing = x * czech;
        const Float64 rho = std::sqrt(southing * southing + westing * westing);
        const Float64 eps = std::atan2(westing, southing);
        const Float64 d = eps / std::sin(s0);
        Float64 s = HALF_PI;
        if (rho != 0)
            s = 2 * (std::atan(std::pow(rho0 / rho, 1 / n) * std::tan(s0 / 2 + QUARTER_PI)) - QUARTER_PI);
        const Float64 u = std::asin(std::cos(ad) * std::sin(s) - std::sin(ad) * std::cos(s) * std::cos(d));
        const Float64 deltav = std::asin(std::cos(s) * std::sin(d) / std::cos(u));
        lam = -deltav / alpha;

        Float64 fi1 = u;
        int i = 100;
        for (; i > 0; --i)
        {
            phi = 2 * (std::atan(std::pow(k, -1 / alpha) * std::pow(std::tan(u / 2 + QUARTER_PI), 1 / alpha)
                * std::pow((1 + e * std::sin(fi1)) / (1 - e * std::sin(fi1)), e / 2)) - QUARTER_PI);
            if (!(std::fabs(fi1 - phi) >= 1e-15))
                break;
            fi1 = phi;
        }
        return i != 0 && std::isfinite(lam) && std::isfinite(phi);
    }
};

template <typename Formulas>
std::unique_ptr<ProjectionMethod> make(const Formulas & formulas)
{
    return std::make_unique<ProjectionMethodOf<Formulas>>(formulas);
}

/// The two standard parallels of a conic projection: `lat_2 = lat_1` if there is one (the callers change it where PROJ differs).
void standardParallels(std::string_view name, const ProjectionParameters & parameters, bool lat_1_required, Float64 & phi1, Float64 & phi2)
{
    /// With `lat_2` alone the first standard parallel is the equator.
    if (lat_1_required && !parameters.has("lat_1") && !parameters.has("lat_2"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The projection `{}` needs the parameter `lat_1`", name);
    phi1 = parameters.angle("lat_1");
    phi2 = parameters.has("lat_2") ? parameters.angle("lat_2") : phi1;
    if (std::fabs(phi1 + phi2) < EPS10)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Invalid parameters of the projection `{}`: the standard parallels `lat_1` and `lat_2` must not be symmetric about the equator",
            name);
    if (std::fabs(phi1) > HALF_PI || std::fabs(phi2) > HALF_PI)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Invalid parameters of the projection `{}`: the standard parallels `lat_1` and `lat_2` must be within 90 degrees", name);
}

[[noreturn]] void throwDegenerate(std::string_view name)
{
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid parameters of the projection `{}`: the cone is degenerate", name);
}

}

std::unique_ptr<ProjectionMethod> createConicProjectionMethod(std::string_view name, ProjectionSetup & setup)
{
    const ProjectionParameters & parameters = setup.parameters;
    ProjectionEllipsoid & ellipsoid = setup.ellipsoid;
    Float64 e = ellipsoid.e;
    Float64 es = ellipsoid.es;

    if (name == "lcc")
    {
        Float64 phi1 = 0;
        Float64 phi2 = 0;
        standardParallels(name, parameters, true, phi1, phi2);
        /// With `lat_1` alone, PostGIS takes the second standard parallel and the origin on the equator
        /// (the command line tools of PROJ take `lat_2 = lat_1` and `lat_0 = lat_1`).
        /// With `lat_1` and `lat_0` there is one standard parallel.
        if (!parameters.has("lat_2") && !parameters.has("lat_0"))
            phi2 = 0;
        const Float64 phi0 = setup.lat_0;

        LambertConformalConic res;
        res.e = e;
        res.k_0 = setup.k_0;
        res.sphere = ellipsoid.isSphere();
        Float64 sinphi = std::sin(phi1);
        const Float64 cosphi = std::cos(phi1);
        res.n = sinphi;
        if (std::fabs(cosphi) < EPS10 || std::fabs(phi1) >= HALF_PI || std::fabs(std::cos(phi2)) < EPS10 || std::fabs(phi2) >= HALF_PI)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid parameters of the projection `lcc`: the standard parallels `lat_1` and `lat_2` must not be at a pole");
        const bool secant = std::fabs(phi1 - phi2) >= EPS10;
        const bool origin_at_pole = std::fabs(std::fabs(phi0) - HALF_PI) < EPS10;
        if (!res.sphere)
        {
            const Float64 m1 = parallelRadius(sinphi, cosphi, es);
            const Float64 ml1 = isometricExp(phi1, sinphi, e);
            if (secant)
            {
                sinphi = std::sin(phi2);
                res.n = std::log(m1 / parallelRadius(sinphi, std::cos(phi2), es));
                if (res.n == 0)
                    throwDegenerate(name);
                const Float64 ml2 = isometricExp(phi2, sinphi, e);
                const Float64 denom = std::log(ml1 / ml2);
                if (denom == 0)
                    throwDegenerate(name);
                res.n /= denom;
            }
            res.rho0 = m1 * std::pow(ml1, -res.n) / res.n;
            res.c = res.rho0;
            res.rho0 *= origin_at_pole ? 0 : std::pow(isometricExp(phi0, std::sin(phi0), e), res.n);
        }
        else
        {
            if (secant)
                res.n = std::log(cosphi / std::cos(phi2)) / std::log(std::tan(QUARTER_PI + 0.5 * phi2) / std::tan(QUARTER_PI + 0.5 * phi1));
            if (res.n == 0)
                throwDegenerate(name);
            res.c = cosphi * std::pow(std::tan(QUARTER_PI + 0.5 * phi1), res.n) / res.n;
            res.rho0 = origin_at_pole ? 0 : res.c * std::pow(std::tan(QUARTER_PI + 0.5 * phi0), -res.n);
        }
        if (!std::isfinite(res.n) || !std::isfinite(res.c) || !std::isfinite(res.rho0) || res.n == 0)
            throwDegenerate(name);
        return make(res);
    }

    if (name == "aea")
    {
        Float64 phi1 = 0;
        Float64 phi2 = 0;
        standardParallels(name, parameters, false, phi1, phi2);
        if (!parameters.has("lat_2"))
            phi2 = parameters.angle("lat_2");
        if (std::fabs(phi1 + phi2) < EPS10)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid parameters of the projection `aea`: "
                "the standard parallels `lat_1` and `lat_2` must not be symmetric about the equator");
        const Float64 phi0 = setup.lat_0;

        AlbersEqualArea res;
        res.e = e;
        res.es = es;
        res.one_es = ellipsoid.one_es;
        res.sphere = ellipsoid.isSphere();
        Float64 sinphi = std::sin(phi1);
        Float64 cosphi = std::cos(phi1);
        res.n = sinphi;
        const bool secant = std::fabs(phi1 - phi2) >= EPS10;
        if (!res.sphere)
        {
            const Float64 m1 = parallelRadius(sinphi, cosphi, es);
            const Float64 ml1 = authalicQ(sinphi, e, ellipsoid.one_es);
            if (secant)
            {
                sinphi = std::sin(phi2);
                cosphi = std::cos(phi2);
                const Float64 m2 = parallelRadius(sinphi, cosphi, es);
                const Float64 ml2 = authalicQ(sinphi, e, ellipsoid.one_es);
                if (ml2 == ml1)
                    throwDegenerate(name);
                res.n = (m1 * m1 - m2 * m2) / (ml2 - ml1);
            }
            if (res.n == 0)
                throwDegenerate(name);
            res.ec = 1 - 0.5 * ellipsoid.one_es * std::log((1 - e) / (1 + e)) / e;
            res.qp = authalicQ(1.0, e, ellipsoid.one_es);
            res.c = m1 * m1 + res.n * ml1;
            res.dd = 1 / res.n;
            res.rho0 = res.dd * std::sqrt(res.c - res.n * authalicQ(std::sin(phi0), e, ellipsoid.one_es));
        }
        else
        {
            if (secant)
                res.n = 0.5 * (res.n + std::sin(phi2));
            if (res.n == 0)
                throwDegenerate(name);
            res.n2 = res.n + res.n;
            res.c = cosphi * cosphi + res.n2 * sinphi;
            res.dd = 1 / res.n;
            res.rho0 = res.dd * std::sqrt(res.c - res.n2 * std::sin(phi0));
        }
        if (!std::isfinite(res.rho0) || !std::isfinite(res.dd))
            throwDegenerate(name);
        return make(res);
    }

    if (name == "eqdc")
    {
        Float64 phi1 = 0;
        Float64 phi2 = 0;
        standardParallels(name, parameters, false, phi1, phi2);
        if (!parameters.has("lat_2"))
            phi2 = parameters.angle("lat_2");
        if (std::fabs(phi1 + phi2) < EPS10)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid parameters of the projection `eqdc`: "
                "the standard parallels `lat_1` and `lat_2` must not be symmetric about the equator");
        const Float64 phi0 = setup.lat_0;

        EquidistantConic res;
        res.sphere = ellipsoid.isSphere();
        Float64 sinphi = std::sin(phi1);
        Float64 cosphi = std::cos(phi1);
        res.n = sinphi;
        const bool secant = std::fabs(phi1 - phi2) >= EPS10;
        if (!res.sphere)
        {
            res.arc = MeridianArc(ellipsoid.n, es);
            const Float64 m1 = parallelRadius(sinphi, cosphi, es);
            const Float64 ml1 = res.arc.length(phi1);
            if (secant)
            {
                sinphi = std::sin(phi2);
                cosphi = std::cos(phi2);
                res.n = (m1 - parallelRadius(sinphi, cosphi, es)) / (res.arc.length(phi2) - ml1);
            }
            if (res.n == 0 || !std::isfinite(res.n))
                throwDegenerate(name);
            res.c = ml1 + m1 / res.n;
            res.rho0 = res.c - res.arc.length(phi0);
        }
        else
        {
            if (secant)
                res.n = (cosphi - std::cos(phi2)) / (phi2 - phi1);
            if (res.n == 0 || !std::isfinite(res.n))
                throwDegenerate(name);
            res.c = phi1 + std::cos(phi1) / res.n;
            res.rho0 = res.c - phi0;
        }
        return make(res);
    }

    if (name == "poly")
    {
        Polyconic res;
        res.sphere = ellipsoid.isSphere();
        res.es = es;
        res.one_es = ellipsoid.one_es;
        res.lat_0 = setup.lat_0;
        if (!res.sphere)
        {
            res.arc = MeridianArc(ellipsoid.n, es);
            res.ml0 = res.arc.length(setup.lat_0);
        }
        else
            res.ml0 = -setup.lat_0;
        return make(res);
    }

    if (name == "krovak")
    {
        /// The projection is defined on the ellipsoid of Bessel only, and PROJ takes it whatever the definition says.
        ellipsoid = parseProjectionEllipsoid("a=6377397.155 es=0.006674372230614");
        e = ellipsoid.e;
        es = ellipsoid.es;
        /// The defaults are the ones of the system S-JTSK: the origin at 49 degrees 30 minutes north,
        /// 42 degrees 30 minutes east of Ferro, which is 17 degrees 40 minutes west of Greenwich.
        if (!parameters.has("lat_0"))
            setup.lat_0 = 0.863937979737193;
        if (!parameters.has("lon_0"))
            setup.lon_0 = 0.7417649320975901 - 0.308341501185665;
        if (!parameters.has("k") && !parameters.has("k_0"))
            setup.k_0 = 0.9999;
        /// The axis of the cone is fixed too: 30 degrees 17 minutes 17.30311 seconds from the pole. PostGIS fails for another one.
        if (parameters.has("alpha") && std::fabs(parameters.angle("alpha") - 30.28813975277778 * DEG_TO_RAD) > 1e-7 * DEG_TO_RAD)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid value of the parameter `alpha` of the projection `krovak`: `{}`, only 30.2881397527778 is supported",
                parameters.get("alpha"));
        const Float64 phi0 = setup.lat_0;

        Krovak res;
        res.e = e;
        res.czech = parameters.flag("czech", true) ? 1 : -1;
        res.alpha = std::sqrt(1 + (es * std::pow(std::cos(phi0), 4)) / (1 - es));
        const Float64 u0 = std::asin(std::sin(phi0) / res.alpha);
        const Float64 g = std::pow((1 + e * std::sin(phi0)) / (1 - e * std::sin(phi0)), res.alpha * e / 2);
        const Float64 tan_half = std::tan(phi0 / 2 + QUARTER_PI);
        if (tan_half == 0 || !std::isfinite(tan_half))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid value of the parameter `lat_0` of the projection `krovak`");
        res.k = std::tan(u0 / 2 + QUARTER_PI) / std::pow(tan_half, res.alpha) * g;
        const Float64 n0 = std::sqrt(1 - es) / (1 - es * std::pow(std::sin(phi0), 2));
        res.n = std::sin(Krovak::s0);
        res.rho0 = setup.k_0 * n0 / std::tan(Krovak::s0);
        res.ad = HALF_PI - Krovak::uq;
        if (!(res.k > 0) || !std::isfinite(res.k))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid value of the parameter `lat_0` of the projection `krovak`");
        return make(res);
    }

    return nullptr;
}

}

}
