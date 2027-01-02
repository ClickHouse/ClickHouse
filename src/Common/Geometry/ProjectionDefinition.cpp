#include <Common/Geometry/ProjectionDefinition.h>

#include <Common/Exception.h>
#include <Common/Geometry/ProjectionMath.h>

#include <fast_float/fast_float.h>

#include <cmath>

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

bool isSpace(char c)
{
    return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v';
}

/// A finite number that takes the whole text. A leading plus sign is allowed.
bool parseNumber(std::string_view text, Float64 & value)
{
    if (!text.empty() && text.front() == '+')
    {
        text.remove_prefix(1);
        if (!text.empty() && (text.front() == '+' || text.front() == '-'))
            return false;
    }
    if (text.empty())
        return false;
    const auto res = fast_float::from_chars(text.data(), text.data() + text.size(), value);
    return res.ec == std::errc() && res.ptr == text.data() + text.size() && std::isfinite(value);
}

struct NamedEllipsoid
{
    std::string_view name;
    Float64 a;
    /// One of the two is given: the reciprocal flattening or the semi-minor axis.
    Float64 rf;
    Float64 b;
};

/// The ellipsoids that PROJ knows by name (`+ellps=`), with the same defining values.
constexpr NamedEllipsoid named_ellipsoids[] =
{
    {"MERIT", 6378137.0, 298.257, 0},
    {"SGS85", 6378136.0, 298.257, 0},
    {"GRS80", 6378137.0, 298.257222101, 0},
    {"IAU76", 6378140.0, 298.257, 0},
    {"airy", 6377563.396, 299.3249646, 0},
    {"APL4.9", 6378137.0, 298.25, 0},
    {"NWL9D", 6378145.0, 298.25, 0},
    {"mod_airy", 6377340.189, 0, 6356034.446},
    {"andrae", 6377104.43, 300.0, 0},
    {"danish", 6377019.2563, 300.0, 0},
    {"aust_SA", 6378160.0, 298.25, 0},
    {"GRS67", 6378160.0, 298.2471674270, 0},
    {"GSK2011", 6378136.5, 298.2564151, 0},
    {"bessel", 6377397.155, 299.1528128, 0},
    {"bess_nam", 6377483.865, 299.1528128, 0},
    {"clrk66", 6378206.4, 0, 6356583.8},
    {"clrk80", 6378249.145, 293.4663, 0},
    {"clrk80ign", 6378249.2, 293.4660212936269, 0},
    {"CPM", 6375738.7, 334.29, 0},
    {"delmbr", 6376428.0, 311.5, 0},
    {"engelis", 6378136.05, 298.2566, 0},
    {"evrst30", 6377276.345, 300.8017, 0},
    {"evrst48", 6377304.063, 300.8017, 0},
    {"evrst56", 6377301.243, 300.8017, 0},
    {"evrst69", 6377295.664, 300.8017, 0},
    {"evrstSS", 6377298.556, 300.8017, 0},
    {"fschr60", 6378166.0, 298.3, 0},
    {"fschr60m", 6378155.0, 298.3, 0},
    {"fschr68", 6378150.0, 298.3, 0},
    {"helmert", 6378200.0, 298.3, 0},
    {"hough", 6378270.0, 297.0, 0},
    {"intl", 6378388.0, 297.0, 0},
    {"krass", 6378245.0, 298.3, 0},
    {"kaula", 6378163.0, 298.24, 0},
    {"lerch", 6378139.0, 298.257, 0},
    {"mprts", 6397300.0, 191.0, 0},
    {"new_intl", 6378157.5, 0, 6356772.2},
    {"plessis", 6376523.0, 0, 6355863.0},
    {"PZ90", 6378136.0, 298.25784, 0},
    {"SEasia", 6378155.0, 0, 6356773.3205},
    {"walbeck", 6376896.0, 0, 6355834.8467},
    {"WGS60", 6378165.0, 298.3, 0},
    {"WGS66", 6378145.0, 298.25, 0},
    {"WGS72", 6378135.0, 298.26, 0},
    {"WGS84", 6378137.0, 298.257223563, 0},
    {"sphere", 6370997.0, 0, 6370997.0},
};

struct NamedDatum
{
    std::string_view name;
    /// The EPSG code of the geographic coordinate reference system of the datum.
    Int32 code;
};

/// The datums that PROJ knows by name (`+datum=`). PROJ takes the transformations of such a datum to WGS 84
/// from the EPSG registry, not from the `+towgs84` of its old table, and so do we (see `ProjectionDatum.h`).
constexpr NamedDatum named_datums[] =
{
    {"WGS84", 4326},
    {"GGRS87", 4121},
    {"NAD83", 4269},
    {"NAD27", 4267},
    {"potsdam", 4314},
    {"carthage", 4223},
    {"hermannskogel", 4312},
    {"ire65", 4299},
    {"nzgd49", 4272},
    {"OSGB36", 4277},
};

struct NamedUnit
{
    std::string_view name;
    Float64 to_meter;
};

constexpr NamedUnit named_units[] =
{
    {"km", 1000.0},
    {"m", 1.0},
    {"dm", 0.1},
    {"cm", 0.01},
    {"mm", 0.001},
    {"kmi", 1852.0},
    {"in", 0.0254},
    {"ft", 0.3048},
    {"yd", 0.9144},
    {"mi", 1609.344},
    {"fath", 1.8288},
    {"ch", 20.1168},
    {"link", 0.201168},
    {"us-in", 100 / 3937.0},
    {"us-ft", 1200 / 3937.0},
    {"us-yd", 3600 / 3937.0},
    {"us-ch", 79200 / 3937.0},
    {"us-mi", 6336000 / 3937.0},
    {"ind-yd", 0.91439523},
    {"ind-ft", 0.30479841},
    {"ind-ch", 20.11669506},
};

struct NamedPrimeMeridian
{
    std::string_view name;
    std::string_view longitude;
};

constexpr NamedPrimeMeridian named_prime_meridians[] =
{
    {"greenwich", "0dE"},
    {"lisbon", "9d07'54.862\"W"},
    {"paris", "2d20'14.025\"E"},
    {"bogota", "74d04'51.3\"W"},
    {"madrid", "3d41'16.58\"W"},
    {"rome", "12d27'8.4\"E"},
    {"bern", "7d26'22.5\"E"},
    {"jakarta", "106d48'27.79\"E"},
    {"ferro", "17d40'W"},
    {"brussels", "4d22'4.71\"E"},
    {"stockholm", "18d3'29.8\"E"},
    {"athens", "23d42'58.815\"E"},
    {"oslo", "10d43'22.5\"E"},
    {"copenhagen", "12d34'40.35\"E"},
};

/// Every parameter that the supported projections read, plus the ones that are accepted and have no effect here.
/// A parameter outside this list is refused: silently ignoring a parameter of a projection that PROJ knows and we do not
/// would give a wrong result.
constexpr std::string_view known_parameters[] =
{
    "proj", "ellps", "datum", "a", "b", "rf", "f", "e", "es", "R", "R_A", "R_V", "R_a", "R_g", "R_h", "R_lat_a", "R_lat_g",
    "towgs84", "nadgrids", "lat_0", "lat_1", "lat_2", "lat_ts", "lon_0", "lon_1", "lon_2", "lonc", "alpha", "gamma",
    "k", "k_0", "x_0", "y_0", "zone", "south", "units", "to_meter", "pm", "axis", "over",
    "no_uoff", "no_off", "no_rot", "czech",
    /// No effect: the definition is always a coordinate reference system, there are no defaults to switch off,
    /// and there is no third coordinate.
    "no_defs", "type", "wktext", "vunits", "vto_meter", "geoidgrids", "title",
};

/// Parameters of PROJ that change the result and are not implemented.
constexpr std::string_view unsupported_parameters[] =
{
    "geoc", "approx", "algo", "guam", "hyperbolic", "init", "h", "sweep", "o_proj", "o_lat_p", "o_lon_p", "o_alpha",
    "o_lon_c", "o_lat_c", "lat_3", "lon_3", "W", "M", "m", "n", "q", "path", "lsat", "theta", "tilt", "azi", "step", "inv",
    "omit_fwd", "omit_inv", "xy_in", "xy_out", "z_in", "z_out", "order", "mod", "aperture", "resolution", "orient",
};

const NamedEllipsoid * findNamedEllipsoid(std::string_view name)
{
    for (const auto & ellipsoid : named_ellipsoids)
        if (ellipsoid.name == name)
            return &ellipsoid;
    return nullptr;
}

/// The radius of the sphere that replaces the ellipsoid: `+R_A` and the like.
void applySpherification(const ProjectionParameters & parameters, ProjectionEllipsoid & ellipsoid)
{
    static constexpr std::string_view keys[] = {"R_A", "R_V", "R_a", "R_g", "R_h", "R_lat_a", "R_lat_g"};
    size_t index = std::size(keys);
    for (size_t i = 0; i < std::size(keys); ++i)
    {
        if (parameters.has(keys[i]))
        {
            index = i;
            break;
        }
    }
    if (index == std::size(keys))
        return;

    Float64 a = ellipsoid.a;
    const Float64 b = ellipsoid.b;
    const Float64 es = ellipsoid.es;
    switch (index)
    {
        case 0: /// The sphere of the same surface area.
            a *= 1 - es * (1 / 6.0 + es * (17 / 360.0 + es * (67 / 3024.0)));
            break;
        case 1: /// The sphere of the same volume.
            a *= 1 - es * (1 / 6.0 + es * (5 / 72.0 + es * (55 / 1296.0)));
            break;
        case 2: /// The arithmetic mean of the axes.
            a = (a + b) / 2;
            break;
        case 3: /// The geometric mean of the axes.
            a = std::sqrt(a * b);
            break;
        case 4: /// The harmonic mean of the axes.
            a = (2 * a * b) / (a + b);
            break;
        default: /// The arithmetic or the geometric mean of the radii of curvature at a latitude.
        {
            const Float64 latitude = parameters.angle(keys[index]);
            if (std::fabs(latitude) > ProjectionMath::HALF_PI)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Invalid value of the parameter `{}` of a projection: the latitude is out of range",
                    keys[index]);
            const Float64 sine = std::sin(latitude);
            const Float64 t = 1 - es * sine * sine;
            if (index == 5)
                a *= (1 - es + t) / (2 * t * std::sqrt(t));
            else
                a *= std::sqrt(1 - es) / t;
            break;
        }
    }
    if (!(a > 0) || !std::isfinite(a))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Invalid ellipsoid of a projection: the radius of the sphere `{}` is not positive", keys[index]);

    ellipsoid = ProjectionEllipsoid{};
    ellipsoid.a = a;
    ellipsoid.finish();
}

/// Sets the shape of the ellipsoid from its semi-minor axis.
void setSemiMinorAxis(ProjectionEllipsoid & ellipsoid, Float64 b)
{
    ellipsoid.b = b;
    ellipsoid.e = 0;
    if (b == ellipsoid.a)
    {
        ellipsoid.f = 0;
        ellipsoid.es = 0;
    }
    else
    {
        ellipsoid.f = (ellipsoid.a - b) / ellipsoid.a;
        ellipsoid.es = 2 * ellipsoid.f - ellipsoid.f * ellipsoid.f;
    }
}

/// Returns true if the ellipsoid is defined by its semi-minor axis, false if by its flattening.
bool setNamedEllipsoid(std::string_view name, ProjectionEllipsoid & ellipsoid)
{
    const NamedEllipsoid * named = findNamedEllipsoid(name);
    if (!named)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown ellipsoid `{}` in the definition of a coordinate reference system", name);
    ellipsoid = ProjectionEllipsoid{};
    ellipsoid.a = named->a;
    if (named->rf != 0)
    {
        ellipsoid.f = 1 / named->rf;
        ellipsoid.es = 2 * ellipsoid.f - ellipsoid.f * ellipsoid.f;
        return false;
    }
    setSemiMinorAxis(ellipsoid, named->b);
    return true;
}

/// The ellipsoid from `+R`, `+ellps`, `+a` and the shape parameters, as PostGIS (the model of coordinate reference systems
/// of PROJ) reads them. `base` is the ellipsoid of the datum if the definition names one: then `+ellps` is not looked at.
///
/// The shape is given by the first of `rf`, `f`, `es`, `e`, `b` that is present. But a named ellipsoid or a datum already
/// has a shape, and it stays unless that first parameter is `b`, or it is `rf` and the ellipsoid is defined by its flattening:
/// `+ellps=GRS80 +es=0` is GRS 1980, `+ellps=clrk66 +rf=300` is Clarke 1866, `+ellps=GRS80 +b=6356000 +es=0` is GRS 1980 too.
void resolveEllipsoid(const ProjectionParameters & parameters, ProjectionEllipsoid & ellipsoid, const ProjectionEllipsoid * base)
{
    /// `+R` overrules everything else.
    if (parameters.has("R"))
    {
        const Float64 radius = parameters.number("R");
        if (!(radius > 0))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid value of the parameter `R` of a projection: {}, must be positive", radius);
        ellipsoid = ProjectionEllipsoid{};
        ellipsoid.a = radius;
        ellipsoid.finish();
        return;
    }

    bool has_size = false;
    bool has_shape = false;
    bool defined_by_b = false;
    if (base)
    {
        ellipsoid = *base;
        has_size = true;
        has_shape = true;
    }
    else if (parameters.has("ellps"))
    {
        defined_by_b = setNamedEllipsoid(parameters.get("ellps"), ellipsoid);
        has_size = true;
        has_shape = true;
    }

    if (parameters.has("a"))
    {
        const Float64 a = parameters.number("a");
        if (!(a > 0))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid value of the parameter `a` of a projection: {}, must be positive", a);
        ellipsoid.a = a;
        /// What defines the shape stays: the semi-minor axis or the flattening.
        if (defined_by_b)
            setSemiMinorAxis(ellipsoid, ellipsoid.b);
        else
            ellipsoid.b = 0;
        has_size = true;
    }

    if (!has_size)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The semi-major axis of the ellipsoid is not given in the definition of a coordinate reference system: `{}`",
            parameters.text());

    static constexpr std::string_view shape_keys[] = {"rf", "f", "es", "e", "b"};
    size_t key = std::size(shape_keys);
    for (size_t i = 0; i < std::size(shape_keys); ++i)
    {
        if (parameters.has(shape_keys[i]))
        {
            key = i;
            break;
        }
    }
    if (key < std::size(shape_keys))
    {
        const Float64 value = parameters.number(shape_keys[key]);
        switch (key)
        {
            case 0:
                if (!(value > 1))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Invalid value of the parameter `rf` of a projection: {}, must be greater than 1", value);
                if (!defined_by_b)
                {
                    ellipsoid.f = 1 / value;
                    ellipsoid.es = 2 * ellipsoid.f - ellipsoid.f * ellipsoid.f;
                    ellipsoid.e = 0;
                    ellipsoid.b = 0;
                }
                break;
            case 1:
                if (!(value >= 0 && value < 1))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Invalid value of the parameter `f` of a projection: {}, must be in [0, 1)", value);
                if (!has_shape)
                {
                    ellipsoid.f = value;
                    ellipsoid.es = 2 * value - value * value;
                    ellipsoid.e = 0;
                    ellipsoid.b = 0;
                }
                break;
            case 2:
                if (!(value >= 0 && value < 1))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Invalid value of the parameter `es` of a projection: {}, must be in [0, 1)", value);
                if (!has_shape)
                {
                    ellipsoid.es = value;
                    ellipsoid.f = 0;
                    ellipsoid.e = 0;
                    ellipsoid.b = 0;
                }
                break;
            case 3:
                if (!(value >= 0 && value < 1))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Invalid value of the parameter `e` of a projection: {}, must be in [0, 1)", value);
                if (!has_shape)
                {
                    ellipsoid.e = value;
                    ellipsoid.es = value * value;
                    ellipsoid.f = 0;
                    ellipsoid.b = 0;
                }
                break;
            default:
                if (!(value > 0))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Invalid value of the parameter `b` of a projection: {}, must be positive", value);
                setSemiMinorAxis(ellipsoid, value);
                break;
        }
    }

    ellipsoid.finish();
    applySpherification(parameters, ellipsoid);
}

}


void ProjectionEllipsoid::finish()
{
    if (!(es >= 0 && es < 1))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid ellipsoid of a projection: the squared eccentricity is {}", es);
    if (e == 0)
        e = std::sqrt(es);
    const Float64 angular_eccentricity = std::asin(e);
    if (f == 0)
        f = 1 - std::cos(angular_eccentricity);
    const Float64 tangent = std::tan(angular_eccentricity / 2);
    n = tangent * tangent;
    if (b == 0)
        b = (1 - f) * a;
    one_es = 1 - es;
    rone_es = 1 / one_es;
}

bool ProjectionEllipsoid::isEquivalentTo(const ProjectionEllipsoid & other) const
{
    if (a == other.a && es == other.es)
        return true;
    /// GRS 1980 and WGS 84.
    const auto is_grs80_or_wgs84 = [](const ProjectionEllipsoid & ellipsoid)
    {
        return ellipsoid.a == 6378137.0 && ellipsoid.f > 0 && std::fabs(1 / ellipsoid.f - 298.2572229) < 1e-5;
    };
    return is_grs80_or_wgs84(*this) && is_grs80_or_wgs84(other);
}


ProjectionParameters::ProjectionParameters(std::string_view text) : source(text)
{
    size_t pos = 0;
    while (pos < text.size())
    {
        while (pos < text.size() && isSpace(text[pos]))
            ++pos;
        if (pos == text.size())
            break;
        const size_t start = pos;
        while (pos < text.size() && !isSpace(text[pos]))
            ++pos;
        std::string_view token = text.substr(start, pos - start);
        if (token.front() == '+')
            token.remove_prefix(1);

        Item item;
        const size_t equals = token.find('=');
        if (equals == std::string_view::npos)
        {
            item.key = token;
        }
        else
        {
            item.key = token.substr(0, equals);
            item.value = token.substr(equals + 1);
            item.has_value = true;
        }
        if (item.key.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot parse the definition of a coordinate reference system: empty parameter name in `{}`", text);
        items.push_back(item);
    }
    if (items.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The definition of a coordinate reference system is empty");
}

const ProjectionParameters::Item * ProjectionParameters::find(std::string_view key) const
{
    for (const Item & item : items)
        if (item.key == key)
            return &item;
    return nullptr;
}

bool ProjectionParameters::has(std::string_view key) const
{
    return find(key) != nullptr;
}

std::string_view ProjectionParameters::get(std::string_view key) const
{
    const Item * item = find(key);
    return item ? item->value : std::string_view();
}

Float64 ProjectionParameters::number(std::string_view key, Float64 default_value) const
{
    const Item * item = find(key);
    if (!item)
        return default_value;
    Float64 value = 0;
    if (!parseNumber(item->value, value))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Invalid value of the parameter `{}` of a projection: `{}` is not a number", key, item->value);
    return value;
}

Float64 ProjectionParameters::angle(std::string_view key, Float64 default_value) const
{
    const Item * item = find(key);
    if (!item)
        return default_value;
    return parseProjectionAngle(item->value, key);
}

Int64 ProjectionParameters::integer(std::string_view key, Int64 default_value) const
{
    const Item * item = find(key);
    if (!item)
        return default_value;
    Float64 value = 0;
    if (!parseNumber(item->value, value) || value != std::floor(value) || std::fabs(value) > 1e15)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Invalid value of the parameter `{}` of a projection: `{}` is not an integer", key, item->value);
    return static_cast<Int64>(value);
}

bool ProjectionParameters::flag(std::string_view key, bool set_by_presence) const
{
    const Item * item = find(key);
    if (!item)
        return false;
    if (set_by_presence)
        return true;
    if (item->value.empty() || item->value.front() == 't' || item->value.front() == 'T')
        return true;
    if (item->value.front() == 'f' || item->value.front() == 'F')
        return false;
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid value of the flag `{}` of a projection: `{}`", key, item->value);
}

void ProjectionParameters::checkAllKnown() const
{
    for (const Item & item : items)
    {
        bool known = false;
        for (const std::string_view name : known_parameters)
        {
            if (item.key == name)
            {
                known = true;
                break;
            }
        }
        if (known)
            continue;
        for (const std::string_view name : unsupported_parameters)
            if (item.key == name)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The parameter `{}` in the definition of a coordinate reference system is not supported: `{}`", item.key, source);
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Unknown parameter `{}` in the definition of a coordinate reference system: `{}`", item.key, source);
    }
}


Float64 parseProjectionAngle(std::string_view text, std::string_view parameter_name)
{
    const auto fail = [&]() -> Float64
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Invalid value of the parameter `{}` of a projection: `{}` is not an angle", parameter_name, text);
    };

    /// Degrees, minutes and seconds in radians, the constants of PROJ.
    static constexpr Float64 unit[] = {ProjectionMath::DEG_TO_RAD, 0.0002908882086657216, 0.0000048481368110953599};

    size_t pos = 0;
    bool negative = false;
    if (pos < text.size() && (text[pos] == '+' || text[pos] == '-'))
    {
        negative = text[pos] == '-';
        ++pos;
    }

    Float64 value = 0;
    size_t next_unit = 0;
    bool any = false;
    while (next_unit < 3 && pos < text.size() && ((text[pos] >= '0' && text[pos] <= '9') || text[pos] == '.'))
    {
        /// A number: digits with an optional fraction. An exponent is not allowed before a unit letter
        /// (`1e` would swallow the suffix `e` of the East), but is allowed for a plain number of degrees.
        const size_t start = pos;
        while (pos < text.size() && ((text[pos] >= '0' && text[pos] <= '9') || text[pos] == '.'))
            ++pos;
        if (next_unit == 0 && pos < text.size() && (text[pos] == 'e' || text[pos] == 'E'))
        {
            size_t exponent = pos + 1;
            if (exponent < text.size() && (text[exponent] == '+' || text[exponent] == '-'))
                ++exponent;
            if (exponent < text.size() && text[exponent] >= '0' && text[exponent] <= '9')
            {
                while (exponent < text.size() && text[exponent] >= '0' && text[exponent] <= '9')
                    ++exponent;
                pos = exponent;
            }
        }
        Float64 number = 0;
        if (!parseNumber(text.substr(start, pos - start), number))
            return fail();
        any = true;

        size_t this_unit = next_unit;
        bool has_suffix = false;
        if (pos < text.size())
        {
            const char c = text[pos];
            if (c == 'd' || c == 'D')
            {
                this_unit = 0;
                has_suffix = true;
                ++pos;
            }
            else if (pos + 1 < text.size() && c == '\xc2' && text[pos + 1] == '\xb0')
            {
                /// The degree sign in UTF-8.
                this_unit = 0;
                has_suffix = true;
                pos += 2;
            }
            else if (c == '\'')
            {
                this_unit = 1;
                has_suffix = true;
                ++pos;
            }
            else if (c == '"')
            {
                this_unit = 2;
                has_suffix = true;
                ++pos;
            }
            else if (c == 'r' || c == 'R')
            {
                /// The whole value is in radians.
                if (next_unit != 0)
                    return fail();
                ++pos;
                value = number;
                break;
            }
        }
        if (this_unit < next_unit)
            return fail();
        value += number * unit[this_unit];
        next_unit = has_suffix ? this_unit + 1 : 3;
    }
    if (!any)
        return fail();

    if (pos < text.size())
    {
        const char c = text[pos];
        if (c == 'N' || c == 'n' || c == 'E' || c == 'e')
        {
            ++pos;
        }
        else if (c == 'S' || c == 's' || c == 'W' || c == 'w')
        {
            negative = !negative;
            ++pos;
        }
    }
    if (pos != text.size() || !std::isfinite(value))
        return fail();
    return negative ? -value : value;
}


ProjectionEllipsoid parseProjectionEllipsoid(std::string_view text)
{
    const ProjectionParameters parameters(text);
    ProjectionEllipsoid ellipsoid;
    resolveEllipsoid(parameters, ellipsoid, nullptr);
    return ellipsoid;
}

void resolveProjectionEllipsoidAndDatum(const ProjectionParameters & parameters, ProjectionEllipsoid & ellipsoid, ProjectionDatum & datum)
{
    ellipsoid = ProjectionEllipsoid{};
    datum = ProjectionDatum{};

    static constexpr std::string_view ellipsoid_keys[] = {"R", "a", "b", "ellps", "f", "rf", "e", "es"};
    bool has_ellipsoid = false;
    /// The parameters that give the ellipsoid by numbers. Next to a datum they make it an unknown datum on another ellipsoid,
    /// so there is no shift (even if the numbers are the ones of the ellipsoid of the datum).
    bool has_numbers = false;
    for (const std::string_view key : ellipsoid_keys)
    {
        has_ellipsoid = has_ellipsoid || parameters.has(key);
        has_numbers = has_numbers || (key != "ellps" && parameters.has(key));
    }
    static constexpr std::string_view sphere_keys[] = {"R_A", "R_V", "R_a", "R_g", "R_h", "R_lat_a", "R_lat_g"};
    std::string_view sphere_key;
    for (const std::string_view key : sphere_keys)
        if (sphere_key.empty() && parameters.has(key))
            sphere_key = key;

    bool has_base = false;
    if (parameters.has("datum"))
    {
        const std::string_view name = parameters.get("datum");
        const NamedDatum * found = nullptr;
        for (const auto & named : named_datums)
            if (named.name == name)
                found = &named;
        if (!found)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown datum `{}` in the definition of a coordinate reference system", name);
        const ProjectionEllipsoid base = parseProjectionEllipsoid(findBuiltinDatumEllipsoid(found->code));
        if (parameters.has("R") || (has_numbers && sphere_key.empty()))
        {
            resolveEllipsoid(parameters, ellipsoid, &base);
        }
        else if (!sphere_key.empty())
        {
            /// PostGIS then shifts the datum between the sphere and the ellipsoids through geocentric coordinates with
            /// the parameters of the list of datums of PROJ, which moves the latitudes by up to 0.2 degrees.
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The parameter `{}` (a sphere in place of the ellipsoid) is not supported together with `+datum`: "
                "give the ellipsoid as `+ellps` (and the transformation to WGS 84 as `+towgs84` if it is needed): `{}`",
                sphere_key, parameters.text());
        }
        else
        {
            datum.kind = ProjectionDatumKind::Known;
            datum.code = found->code;
            ellipsoid = base;
        }
        has_base = true;
    }
    else if (!has_ellipsoid)
    {
        /// PROJ takes WGS 84 when the definition says nothing about the figure of the Earth, unless it is told not to.
        if (parameters.has("no_defs"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The ellipsoid is not given in the definition of a coordinate reference system "
                "(with `+no_defs` there is no default one): `{}`", parameters.text());
        if (sphere_key.empty())
        {
            datum.kind = ProjectionDatumKind::Known;
            datum.code = 4326;
            ellipsoid = parseProjectionEllipsoid(findBuiltinDatumEllipsoid(4326));
        }
        else
        {
            /// A sphere in place of the default ellipsoid, which is GRS 1980 here; and the datum is not known.
            const ProjectionEllipsoid base = parseProjectionEllipsoid("ellps=GRS80");
            resolveEllipsoid(parameters, ellipsoid, &base);
        }
        has_base = true;
    }

    /// A datum fixes the ellipsoid; without it the ellipsoid comes from the parameters.
    if (!has_base)
        resolveEllipsoid(parameters, ellipsoid, nullptr);

    /// The null grid overrules `+towgs84`, and WGS 84 itself has no transformation to WGS 84 (PostGIS ignores both for it).
    const bool is_wgs84 = datum.kind == ProjectionDatumKind::Known && datum.code == 4326;
    if (parameters.has("nadgrids"))
    {
        /// The only "grid" that needs no file is the null grid: the coordinates are already the ones of WGS 84.
        const std::string_view grids = parameters.get("nadgrids");
        if (grids != "@null" && grids != "null")
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Datum shifts by grids are not supported: `+nadgrids={}` in the definition of a coordinate reference system "
                "(only `+nadgrids=@null` is accepted; give the transformation as `+towgs84`)", grids);
        if (!is_wgs84)
        {
            datum = ProjectionDatum{};
            datum.kind = ProjectionDatumKind::SameAsWGS84;
        }
    }
    else if (parameters.has("towgs84"))
    {
        /// An explicit transformation to WGS 84 replaces the one of the datum.
        std::string_view list = parameters.get("towgs84");
        ProjectionDatum explicit_datum;
        explicit_datum.kind = ProjectionDatumKind::ToWGS84;
        size_t count = 0;
        while (true)
        {
            const size_t comma = list.find(',');
            const std::string_view element = list.substr(0, comma);
            Float64 value = 0;
            if (count == 7 || !parseNumber(element, value))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Invalid value of the parameter `towgs84` of a projection: `{}`, must be 3 or 7 numbers separated by commas",
                    parameters.get("towgs84"));
            explicit_datum.to_wgs84[count] = value;
            ++count;
            if (comma == std::string_view::npos)
                break;
            list.remove_prefix(comma + 1);
        }
        if (count != 3 && count != 7)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid value of the parameter `towgs84` of a projection: `{}`, must be 3 or 7 numbers separated by commas",
                parameters.get("towgs84"));
        if (!is_wgs84)
            datum = explicit_datum;
    }
}

Float64 resolveProjectionUnits(const ProjectionParameters & parameters)
{
    if (parameters.has("units"))
    {
        const std::string_view name = parameters.get("units");
        for (const auto & named : named_units)
            if (named.name == name)
                return named.to_meter;
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown unit `{}` in the definition of a coordinate reference system", name);
    }
    if (parameters.has("to_meter"))
    {
        const Float64 to_meter = parameters.number("to_meter");
        if (!(to_meter > 0))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid value of the parameter `to_meter` of a projection: {}, must be positive", to_meter);
        return to_meter;
    }
    return 1;
}

Float64 resolveProjectionPrimeMeridian(const ProjectionParameters & parameters)
{
    if (!parameters.has("pm"))
        return 0;
    const std::string_view value = parameters.get("pm");
    for (const auto & named : named_prime_meridians)
        if (named.name == value)
            return parseProjectionAngle(named.longitude, "pm");
    if (value.empty()
        || !((value.front() >= '0' && value.front() <= '9') || value.front() == '-' || value.front() == '+' || value.front() == '.'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown prime meridian `{}` in the definition of a coordinate reference system", value);
    return parseProjectionAngle(value, "pm");
}

}

}
