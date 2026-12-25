#include <Common/Geometry/ProjectionMethods.h>

#include <Common/Exception.h>
#include <Common/Geometry/ProjectionMath.h>

#include <algorithm>
#include <cmath>
#include <numbers>

/// The projections of the whole world (sinusoidal, Mollweide, Robinson, Eckert IV, van der Grinten, Equal Earth),
/// the New Zealand Map Grid, and the list of all projections.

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

/// Sinusoidal: Snyder, chapter 30.
struct Sinusoidal
{
    Float64 es = 0;
    MeridianArc arc;
    bool sphere = false;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        if (sphere)
        {
            x = lam * std::cos(phi);
            y = phi;
            return true;
        }
        const Float64 s = std::sin(phi);
        y = arc.length(phi);
        x = lam * std::cos(phi) / std::sqrt(1 - es * s * s);
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        if (sphere)
        {
            phi = y;
            lam = x / std::cos(y);
            return std::isfinite(lam);
        }
        phi = arc.latitude(y);
        Float64 s = std::fabs(phi);
        if (s < HALF_PI)
        {
            s = std::sin(phi);
            lam = x * std::sqrt(1 - es * s * s) / std::cos(phi);
        }
        else if (s - EPS10 < HALF_PI)
            lam = 0;
        else
            return false;
        return true;
    }
};

/// Mollweide: Snyder, chapter 31.
struct Mollweide
{
    static constexpr Float64 c_x = 0.90031631615710606956;
    static constexpr Float64 c_y = std::numbers::sqrt2;
    static constexpr Float64 c_p = PI;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        const Float64 k = c_p * std::sin(phi);
        int i = 30;
        for (; i > 0; --i)
        {
            const Float64 v = (phi + std::sin(phi) - k) / (1 + std::cos(phi));
            phi -= v;
            if (std::fabs(v) < 1e-7)
                break;
        }
        if (i == 0)
            phi = phi < 0 ? -HALF_PI : HALF_PI;
        else
            phi *= 0.5;
        x = c_x * lam * std::cos(phi);
        y = c_y * std::sin(phi);
        return std::isfinite(x) && std::isfinite(y);
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        if (!arcsineTolerant(y / c_y, phi))
            return false;
        lam = x / (c_x * std::cos(phi));
        /// The meridians 180 degrees from the central one are the edge of the map, and the points of the edge are points
        /// of the map: the division can give a little more than pi for them.
        if (!(std::fabs(lam) <= PI))
        {
            if (!(std::fabs(lam) <= PI + EPS10))
                return false;
            lam = lam < 0 ? -PI : PI;
        }
        phi += phi;
        return arcsineTolerant((phi + std::sin(phi)) / c_p, phi);
    }
};

/// Robinson: a table of Arthur Robinson for every 5 degrees of latitude, interpolated by cubic polynomials
/// (the coefficients are the ones of PROJ, in single precision as there).
struct Robinson
{
    struct Coefficients
    {
        Float32 c0;
        Float32 c1;
        Float32 c2;
        Float32 c3;
    };

    /// The numbers of the two tables are data: one that is close to a mathematical constant is not that constant.
    /// NOLINTBEGIN(modernize-use-std-numbers)
    static constexpr Coefficients table_x[] =
    {
        {1.0f, 2.2199e-17f, -7.15515e-05f, 3.1103e-06f},
        {0.9986f, -0.000482243f, -2.4897e-05f, -1.3309e-06f},
        {0.9954f, -0.00083103f, -4.48605e-05f, -9.86701e-07f},
        {0.99f, -0.00135364f, -5.9661e-05f, 3.6777e-06f},
        {0.9822f, -0.00167442f, -4.49547e-06f, -5.72411e-06f},
        {0.973f, -0.00214868f, -9.03571e-05f, 1.8736e-08f},
        {0.96f, -0.00305085f, -9.00761e-05f, 1.64917e-06f},
        {0.9427f, -0.00382792f, -6.53386e-05f, -2.6154e-06f},
        {0.9216f, -0.00467746f, -0.00010457f, 4.81243e-06f},
        {0.8962f, -0.00536223f, -3.23831e-05f, -5.43432e-06f},
        {0.8679f, -0.00609363f, -0.000113898f, 3.32484e-06f},
        {0.835f, -0.00698325f, -6.40253e-05f, 9.34959e-07f},
        {0.7986f, -0.00755338f, -5.00009e-05f, 9.35324e-07f},
        {0.7597f, -0.00798324f, -3.5971e-05f, -2.27626e-06f},
        {0.7186f, -0.00851367f, -7.01149e-05f, -8.6303e-06f},
        {0.6732f, -0.00986209f, -0.000199569f, 1.91974e-05f},
        {0.6213f, -0.010418f, 8.83923e-05f, 6.24051e-06f},
        {0.5722f, -0.00906601f, 0.000182f, 6.24051e-06f},
        {0.5322f, -0.00677797f, 0.000275608f, 6.24051e-06f},
    };

    static constexpr Coefficients table_y[] =
    {
        {-5.20417e-18f, 0.0124f, 1.21431e-18f, -8.45284e-11f},
        {0.062f, 0.0124f, -1.26793e-09f, 4.22642e-10f},
        {0.124f, 0.0124f, 5.07171e-09f, -1.60604e-09f},
        {0.186f, 0.0123999f, -1.90189e-08f, 6.00152e-09f},
        {0.248f, 0.0124002f, 7.10039e-08f, -2.24e-08f},
        {0.31f, 0.0123992f, -2.64997e-07f, 8.35986e-08f},
        {0.372f, 0.0124029f, 9.88983e-07f, -3.11994e-07f},
        {0.434f, 0.0123893f, -3.69093e-06f, -4.35621e-07f},
        {0.4958f, 0.0123198f, -1.02252e-05f, -3.45523e-07f},
        {0.5571f, 0.0121916f, -1.54081e-05f, -5.82288e-07f},
        {0.6176f, 0.0119938f, -2.41424e-05f, -5.25327e-07f},
        {0.6769f, 0.011713f, -3.20223e-05f, -5.16405e-07f},
        {0.7346f, 0.0113541f, -3.97684e-05f, -6.09052e-07f},
        {0.7903f, 0.0109107f, -4.89042e-05f, -1.04739e-06f},
        {0.8435f, 0.0103431f, -6.4615e-05f, -1.40374e-09f},
        {0.8936f, 0.00969686f, -6.4636e-05f, -8.547e-06f},
        {0.9394f, 0.00840947f, -0.000192841f, -4.2106e-06f},
        {0.9761f, 0.00616527f, -0.000256f, -4.2106e-06f},
        {1.0f, 0.00328947f, -0.000319159f, -4.2106e-06f},
    };
    /// NOLINTEND(modernize-use-std-numbers)

    static constexpr Float64 fxc = 0.8487;
    static constexpr Float64 fyc = 1.3523;
    /// 180 / (5 * pi): the number of the 5-degree intervals in a radian, and the reciprocal.
    static constexpr Float64 c1 = 11.45915590261646417544;
    static constexpr Float64 rc1 = 0.08726646259971647884;
    static constexpr int nodes = 18;

    static Float64 value(const Coefficients & c, Float64 z)
    {
        return static_cast<Float64>(c.c0)
            + z * (static_cast<Float64>(c.c1) + z * (static_cast<Float64>(c.c2) + z * static_cast<Float64>(c.c3)));
    }

    static Float64 derivative(const Coefficients & c, Float64 z)
    {
        return static_cast<Float64>(c.c1) + 2 * z * static_cast<Float64>(c.c2) + z * z * 3 * static_cast<Float64>(c.c3);
    }

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        Float64 dphi = std::fabs(phi);
        if (!(dphi <= HALF_PI + 1e-9))
            return false;
        const int i = std::min(static_cast<int>(std::floor(dphi * c1 + 1e-15)), nodes);
        dphi = RAD_TO_DEG * (dphi - rc1 * i);
        x = value(table_x[i], dphi) * fxc * lam;
        y = value(table_y[i], dphi) * fyc;
        if (phi < 0)
            y = -y;
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        lam = x / fxc;
        phi = std::fabs(y / fyc);
        if (!(phi <= 1.000001))
            return false;
        if (phi >= 1)
        {
            phi = y < 0 ? -HALF_PI : HALF_PI;
            lam /= static_cast<Float64>(table_x[nodes].c0);
        }
        else
        {
            int i = static_cast<int>(std::floor(phi * nodes));
            if (i < 0 || i >= nodes)
                return false;
            while (true)
            {
                if (static_cast<Float64>(table_y[i].c0) > phi)
                {
                    if (i == 0)
                        return false;
                    --i;
                }
                else if (static_cast<Float64>(table_y[i + 1].c0) <= phi)
                {
                    if (i + 1 >= nodes)
                        return false;
                    ++i;
                }
                else
                    break;
            }
            const Coefficients & t_coefficients = table_y[i];
            Float64 t = 5 * (phi - static_cast<Float64>(t_coefficients.c0))
                / (static_cast<Float64>(table_y[i + 1].c0) - static_cast<Float64>(t_coefficients.c0));
            int iterations = 100;
            for (; iterations > 0; --iterations)
            {
                const Float64 t1 = (value(t_coefficients, t) - phi) / derivative(t_coefficients, t);
                t -= t1;
                if (std::fabs(t1) < 1e-10)
                    break;
            }
            if (iterations == 0)
                return false;
            phi = (5 * i + t) * DEG_TO_RAD;
            if (y < 0)
                phi = -phi;
            lam /= value(table_x[i], t);
        }
        return std::fabs(lam) <= PI;
    }
};

/// Eckert IV: Snyder, chapter 32.
struct EckertIV
{
    static constexpr Float64 c_x = 0.42223820031577120149;
    static constexpr Float64 c_y = 1.32650042817700232218;
    static constexpr Float64 rc_y = 0.75386330736002178205;
    static constexpr Float64 c_p = 3.57079632679489661922;
    static constexpr Float64 rc_p = 0.28004957675577868795;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        const Float64 p = c_p * std::sin(phi);
        Float64 v = phi * phi;
        phi *= 0.895168 + v * (0.0218849 + v * 0.00826809);
        int i = 6;
        for (; i > 0; --i)
        {
            const Float64 c = std::cos(phi);
            const Float64 s = std::sin(phi);
            v = (phi + s * (c + 2) - p) / (1 + c * (c + 2) - s * s);
            phi -= v;
            if (std::fabs(v) < 1e-7)
                break;
        }
        if (i == 0)
        {
            x = c_x * lam;
            y = phi < 0 ? -c_y : c_y;
        }
        else
        {
            x = c_x * lam * (1 + std::cos(phi));
            y = c_y * std::sin(phi);
        }
        return std::isfinite(x) && std::isfinite(y);
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        if (!arcsineTolerant(y * rc_y, phi))
            return false;
        const Float64 c = std::cos(phi);
        lam = x / (c_x * (1 + c));
        return arcsineTolerant((phi + std::sin(phi) * (c + 2)) * rc_p, phi);
    }
};

/// Van der Grinten: Snyder, chapter 29.
struct VanDerGrinten
{
    static constexpr Float64 tolerance = 1e-10;
    static constexpr Float64 third = 0.33333333333333333333;
    static constexpr Float64 c2_27 = 0.07407407407407407407;
    static constexpr Float64 pi4_3 = 4.18879020478639098458;
    static constexpr Float64 pi_sq = 9.86960440108935861869;
    static constexpr Float64 two_pi_sq = 19.73920880217871723738;
    static constexpr Float64 half_pi_sq = 4.93480220054467930934;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        Float64 p2 = std::fabs(phi / HALF_PI);
        if (!(p2 - tolerance <= 1))
            return false;
        p2 = std::min(p2, 1.0);
        if (std::fabs(phi) <= tolerance)
        {
            x = lam;
            y = 0;
        }
        else if (std::fabs(lam) <= tolerance || std::fabs(p2 - 1) < tolerance)
        {
            x = 0;
            y = PI * std::tan(0.5 * std::asin(p2));
            if (phi < 0)
                y = -y;
        }
        else
        {
            const Float64 al = 0.5 * std::fabs(PI / lam - lam / PI);
            const Float64 al2 = al * al;
            Float64 g = std::sqrt(1 - p2 * p2);
            g = g / (p2 + g - 1);
            const Float64 g2 = g * g;
            p2 = g * (2 / p2 - 1);
            p2 = p2 * p2;
            x = g - p2;
            g = p2 + al2;
            x = PI * (al * x + std::sqrt(al2 * x * x - g * (g2 - p2))) / g;
            if (lam < 0)
                x = -x;
            y = std::fabs(x / PI);
            y = 1 - y * (y + 2 * al);
            if (y < -tolerance)
                return false;
            if (y < 0)
                y = 0;
            else
                y = std::sqrt(y) * (phi < 0 ? -PI : PI);
        }
        return std::isfinite(x) && std::isfinite(y);
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        const Float64 x2 = x * x;
        const Float64 ay = std::fabs(y);
        if (ay < tolerance)
        {
            phi = 0;
            const Float64 t = x2 * x2 + two_pi_sq * (x2 + half_pi_sq);
            lam = std::fabs(x) <= tolerance ? 0 : 0.5 * (x2 - pi_sq + std::sqrt(t)) / x;
            return true;
        }
        const Float64 y2 = y * y;
        const Float64 r = x2 + y2;
        const Float64 r2 = r * r;
        const Float64 c1 = -PI * ay * (r + pi_sq);
        const Float64 c3 = r2 + TWO_PI * (ay * r + PI * (y2 + PI * (ay + HALF_PI)));
        Float64 c2 = c1 + pi_sq * (r - 3 * y2);
        const Float64 c0 = PI * ay;
        c2 /= c3;
        const Float64 al = c1 / c3 - third * c2 * c2;
        const Float64 m = 2 * std::sqrt(-third * al);
        Float64 d = c2_27 * c2 * c2 * c2 + (c0 * c0 - third * c2 * c1) / c3;
        const Float64 al_mul_m = al * m;
        if (!(std::fabs(al_mul_m) >= 1e-16))
            return false;
        d = 3 * d / al_mul_m;
        Float64 t = std::fabs(d);
        if (!(t - tolerance <= 1))
            return false;
        d = t > 1 ? (d > 0 ? 0 : PI) : std::acos(d);
        if (r > pi_sq)
            d = TWO_PI - d;
        phi = PI * (m * std::cos(d * third + pi4_3) - third * c2);
        if (y < 0)
            phi = -phi;
        t = r2 + two_pi_sq * (x2 - y2 + half_pi_sq);
        lam = std::fabs(x) <= tolerance ? 0 : 0.5 * (r - pi_sq + (t <= 0 ? 0 : std::sqrt(t))) / x;
        return std::isfinite(phi) && std::isfinite(lam);
    }
};

/// The New Zealand Map Grid: a conformal projection given as a complex polynomial of the isometric latitude
/// (Land Information New Zealand, the technical note of W. I. Reilly, 1973).
struct NewZealandMapGrid
{
    struct Complex
    {
        Float64 re;
        Float64 im;
    };

    static constexpr Complex bf[] =
    {
        {0.7557853228, 0.0},
        {0.249204646, 0.003371507},
        {-0.001541739, 0.041058560},
        {-0.10162907, 0.01727609},
        {-0.26623489, -0.36249218},
        {-0.6870983, -1.1651967},
    };

    static constexpr Float64 tphi[]
        = {1.5627014243, 0.5185406398, -0.03333098, -0.1052906, -0.0368594, 0.007317, 0.01220, 0.00394, -0.0013};
    static constexpr Float64 tpsi[]
        = {0.6399175073, -0.1358797613, 0.063294409, -0.02526853, 0.0117879, -0.0055161, 0.0026906, -0.001333, 0.00067, -0.00034};

    /// The latitude is taken in units of 100 000 arc seconds.
    static constexpr Float64 sec5_to_rad = 0.4848136811095359935899141023;
    static constexpr Float64 rad_to_sec5 = 2.062648062470963551564733573;

    Float64 lat_0 = 0;

    /// The polynomial `sum bf[k] * z^(k + 1)` and its derivative.
    static Complex polynomial(Complex z, Complex * derivative)
    {
        Complex a = bf[5];
        Complex b = a;
        bool first = true;
        for (int k = 4; k >= 0; --k)
        {
            if (first)
                first = false;
            else
            {
                const Float64 t = b.re;
                b.re = a.re + z.re * t - z.im * b.im;
                b.im = a.im + z.re * b.im + z.im * t;
            }
            const Float64 t = a.re;
            a.re = bf[k].re + z.re * t - z.im * a.im;
            a.im = bf[k].im + z.re * a.im + z.im * t;
        }
        {
            const Float64 t = b.re;
            b.re = a.re + z.re * t - z.im * b.im;
            b.im = a.im + z.re * b.im + z.im * t;
        }
        const Float64 t = a.re;
        a.re = z.re * t - z.im * a.im;
        a.im = z.re * a.im + z.im * t;
        if (derivative)
            *derivative = b;
        return a;
    }

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        phi = (phi - lat_0) * rad_to_sec5;
        Float64 psi = tpsi[9];
        for (int i = 8; i >= 0; --i)
            psi = tpsi[i] + phi * psi;
        psi *= phi;
        const Complex p = polynomial(Complex{psi, lam}, nullptr);
        x = p.im;
        y = p.re;
        return std::isfinite(x) && std::isfinite(y);
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        Complex p{y, x};
        int iterations = 20;
        for (; iterations > 0; --iterations)
        {
            Complex fp{};
            Complex f = polynomial(p, &fp);
            f.re -= y;
            f.im -= x;
            const Float64 den = fp.re * fp.re + fp.im * fp.im;
            const Float64 d_re = -(f.re * fp.re + f.im * fp.im) / den;
            const Float64 d_im = -(f.im * fp.re - f.re * fp.im) / den;
            p.re += d_re;
            p.im += d_im;
            if (!((std::fabs(d_re) + std::fabs(d_im)) > 1e-10))
                break;
        }
        if (iterations == 0 || !std::isfinite(p.re) || !std::isfinite(p.im))
            return false;
        lam = p.im;
        phi = tphi[8];
        for (int i = 7; i >= 0; --i)
            phi = tphi[i] + p.re * phi;
        phi = lat_0 + p.re * phi * sec5_to_rad;
        return true;
    }
};

/// Equal Earth: Savric, Patterson, Jenny (2018).
struct EqualEarth
{
    static constexpr Float64 a1 = 1.340264;
    static constexpr Float64 a2 = -0.081106;
    static constexpr Float64 a3 = 0.000893;
    static constexpr Float64 a4 = 0.003796;
    static constexpr Float64 m = 0.86602540378443864676;
    static constexpr Float64 max_y = 1.3173627591574;

    Float64 e = 0;
    Float64 es = 0;
    Float64 one_es = 1;
    Float64 qp = 2;
    Float64 rqda = 1;
    bool sphere = false;

    bool forward(Float64 lam, Float64 phi, Float64 & x, Float64 & y) const
    {
        Float64 sbeta = std::sin(phi);
        if (!sphere)
        {
            sbeta = authalicQ(sbeta, e, one_es) / qp;
            if (std::fabs(sbeta) > 1)
                sbeta = sbeta > 0 ? 1 : -1;
        }
        const Float64 psi = std::asin(m * sbeta);
        const Float64 psi2 = psi * psi;
        const Float64 psi6 = psi2 * psi2 * psi2;
        x = lam * std::cos(psi) / (m * (a1 + 3 * a2 * psi2 + psi6 * (7 * a3 + 9 * a4 * psi2)));
        y = psi * (a1 + a2 * psi2 + psi6 * (a3 + a4 * psi2));
        x *= rqda;
        y *= rqda;
        return true;
    }

    bool inverse(Float64 x, Float64 y, Float64 & lam, Float64 & phi) const
    {
        x /= rqda;
        y /= rqda;
        if (std::fabs(y) > max_y)
            y = y < 0 ? -max_y : max_y;
        Float64 yc = y;
        int i = 12;
        for (; i > 0; --i)
        {
            const Float64 y2 = yc * yc;
            const Float64 y6 = y2 * y2 * y2;
            const Float64 f = yc * (a1 + a2 * y2 + y6 * (a3 + a4 * y2)) - y;
            const Float64 fder = a1 + 3 * a2 * y2 + y6 * (7 * a3 + 9 * a4 * y2);
            const Float64 step = f / fder;
            yc -= step;
            if (!(std::fabs(step) >= 1e-11))
                break;
        }
        if (i == 0)
            return false;
        const Float64 y2 = yc * yc;
        const Float64 y6 = y2 * y2 * y2;
        lam = m * x * (a1 + 3 * a2 * y2 + y6 * (7 * a3 + 9 * a4 * y2)) / std::cos(yc);
        Float64 beta = 0;
        if (!arcsineTolerant(std::sin(yc) / m, beta))
            return false;
        phi = sphere ? beta : latitudeFromAuthalic(beta, es, e, one_es, qp);
        return std::isfinite(lam);
    }
};

template <typename Formulas>
std::unique_ptr<ProjectionMethod> make(const Formulas & formulas)
{
    return std::make_unique<ProjectionMethodOf<Formulas>>(formulas);
}

constexpr std::string_view all_methods[] =
{
    "longlat", "latlong", "lonlat", "latlon",
    "merc", "webmerc", "tmerc", "etmerc", "utm", "eqc", "cea", "mill", "somerc", "omerc", "cass",
    "lcc", "aea", "eqdc", "poly", "krovak",
    "laea", "stere", "ups", "sterea", "gnom", "ortho", "aeqd",
    "sinu", "moll", "robin", "eck4", "vandg", "nzmg", "eqearth",
};

}

std::unique_ptr<ProjectionMethod> createWorldProjectionMethod(std::string_view name, ProjectionSetup & setup)
{
    ProjectionEllipsoid & ellipsoid = setup.ellipsoid;

    if (name == "sinu")
    {
        Sinusoidal res;
        res.sphere = ellipsoid.isSphere();
        res.es = ellipsoid.es;
        if (!res.sphere)
            res.arc = MeridianArc(ellipsoid.n, ellipsoid.es);
        return make(res);
    }

    if (name == "moll")
    {
        makeProjectionSphere(ellipsoid);
        return make(Mollweide{});
    }

    if (name == "robin")
    {
        makeProjectionSphere(ellipsoid);
        return make(Robinson{});
    }

    if (name == "eck4")
    {
        makeProjectionSphere(ellipsoid);
        return make(EckertIV{});
    }

    if (name == "vandg")
    {
        makeProjectionAuthalicSphere(ellipsoid);
        return make(VanDerGrinten{});
    }

    if (name == "nzmg")
    {
        /// The grid is defined on the International ellipsoid, with this origin and these false coordinates only.
        ellipsoid = parseProjectionEllipsoid("ellps=intl");
        setup.lon_0 = DEG_TO_RAD * 173.0;
        setup.lat_0 = DEG_TO_RAD * -41.0;
        setup.x_0 = 2510000.0;
        setup.y_0 = 6023150.0;
        NewZealandMapGrid res;
        res.lat_0 = setup.lat_0;
        return make(res);
    }

    if (name == "eqearth")
    {
        EqualEarth res;
        res.sphere = ellipsoid.isSphere();
        res.e = ellipsoid.e;
        res.es = ellipsoid.es;
        res.one_es = ellipsoid.one_es;
        if (!res.sphere)
        {
            res.qp = authalicQ(1.0, ellipsoid.e, ellipsoid.one_es);
            res.rqda = std::sqrt(0.5 * res.qp);
        }
        return make(res);
    }

    return nullptr;
}

std::unique_ptr<ProjectionMethod> createProjectionMethod(std::string_view name, ProjectionSetup & setup)
{
    std::unique_ptr<ProjectionMethod> res = createCylindricalProjectionMethod(name, setup);
    if (!res)
        res = createConicProjectionMethod(name, setup);
    if (!res)
        res = createAzimuthalProjectionMethod(name, setup);
    if (!res)
        res = createWorldProjectionMethod(name, setup);
    if (res)
        return res;

    if (name == "geocent" || name == "cart")
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The projection `{}` (geocentric coordinates) needs three coordinates and is not supported as a coordinate reference system",
            name);
    if (name == "pipeline")
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Transformation pipelines (`+proj=pipeline`) are not supported: give the source and the target coordinate reference systems");
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown projection `{}` in the definition of a coordinate reference system", name);
}

void listProjectionMethods(Vector<std::string_view> & names)
{
    names.clear();
    for (const std::string_view name : all_methods)
        names.push_back(name);
}

}

}
