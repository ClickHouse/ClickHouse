#include <Common/Geometry/Projections.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/ProjectionDatum.h>
#include <Common/Geometry/ProjectionDefinition.h>
#include <Common/Geometry/ProjectionMath.h>
#include <Common/Geometry/ProjectionMethods.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <utility>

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

/// One side of a transformation: a coordinate reference system that is ready to convert coordinates.
struct System
{
    /// The coordinates are the longitude and the latitude in degrees.
    bool geographic = false;
    std::unique_ptr<ProjectionMethod> method;
    /// The ellipsoid of the datum and how the datum is related to WGS 84.
    ProjectionEllipsoid ellipsoid;
    ProjectionDatum datum;
    /// What PROJ applies around the formulas of a projection: the semi-major axis, the central meridian in radians,
    /// the false easting and northing in meters, the unit of the coordinates in meters.
    Float64 a = 1;
    Float64 lon_0 = 0;
    Float64 x_0 = 0;
    Float64 y_0 = 0;
    Float64 to_meter = 1;
    /// The prime meridian east of Greenwich, in radians.
    Float64 pm = 0;
    /// Do not bring the longitudes to [-180, 180].
    bool over = false;
    /// `+axis`: the first coordinate is the northing or the southing (not for `neu`, which PostGIS turns into `enu`),
    /// and -1 if the axis of the easting points to the west (of the northing, to the south).
    bool custom_axis = false;
    bool swap_axes = false;
    Float64 sign_x = 1;
    Float64 sign_y = 1;
    /// The code, if the system is given by it; otherwise -1.
    Int64 code = -1;
    /// For the messages: `EPSG:27700` or the PROJ string.
    String description;
};

bool equalsIgnoreCase(std::string_view lhs, std::string_view rhs)
{
    if (lhs.size() != rhs.size())
        return false;
    for (size_t i = 0; i < lhs.size(); ++i)
    {
        const char a = lhs[i] >= 'a' && lhs[i] <= 'z' ? static_cast<char>(lhs[i] - 'a' + 'A') : lhs[i];
        const char b = rhs[i] >= 'a' && rhs[i] <= 'z' ? static_cast<char>(rhs[i] - 'a' + 'A') : rhs[i];
        if (a != b)
            return false;
    }
    return true;
}

std::string_view trim(std::string_view text)
{
    const auto is_space = [](char c) { return c == ' ' || c == '\t' || c == '\n' || c == '\r'; };
    while (!text.empty() && is_space(text.front()))
        text.remove_prefix(1);
    while (!text.empty() && is_space(text.back()))
        text.remove_suffix(1);
    return text;
}

bool parseCode(std::string_view text, Int64 & code)
{
    if (text.empty() || text.size() > 9)
        return false;
    code = 0;
    for (const char c : text)
    {
        if (c < '0' || c > '9')
            return false;
        code = code * 10 + (c - '0');
    }
    return true;
}

/// `EPSG:4326`, `ESRI:54009`, `urn:ogc:def:crs:EPSG::4326`, `http://www.opengis.net/def/crs/EPSG/0/4326`, `OGC:CRS84`.
/// Returns false if the text does not have the form of an authority and a code.
bool parseAuthorityCode(std::string_view text, char & authority, Int64 & code)
{
    /// The forms with the authority, the version (usually empty) and the code, and what separates them.
    static constexpr std::pair<std::string_view, char> long_forms[] =
    {
        {"urn:ogc:def:crs:", ':'},
        {"http://www.opengis.net/def/crs/", '/'},
        {"https://www.opengis.net/def/crs/", '/'},
    };
    std::string_view authority_name;
    std::string_view code_text;
    bool is_long_form = false;
    for (const auto & [prefix, separator] : long_forms)
    {
        if (text.size() <= prefix.size() || !equalsIgnoreCase(text.substr(0, prefix.size()), prefix))
            continue;
        std::string_view rest = text.substr(prefix.size());
        const size_t first = rest.find(separator);
        if (first == std::string_view::npos)
            return false;
        authority_name = rest.substr(0, first);
        rest.remove_prefix(first + 1);
        const size_t second = rest.find(separator);
        if (second == std::string_view::npos)
            return false;
        code_text = rest.substr(second + 1);
        is_long_form = true;
        break;
    }
    if (!is_long_form)
    {
        const size_t colon = text.find(':');
        if (colon == std::string_view::npos || text.find_first_of(" +=") != std::string_view::npos)
            return false;
        authority_name = text.substr(0, colon);
        code_text = text.substr(colon + 1);
    }

    if (equalsIgnoreCase(authority_name, "OGC"))
    {
        /// The longitude and the latitude of WGS 84, NAD83 and NAD27.
        static constexpr std::pair<std::string_view, Int64> ogc_systems[] = {{"CRS84", 4326}, {"CRS83", 4269}, {"CRS27", 4267}};
        for (const auto & [name, system_code] : ogc_systems)
        {
            if (equalsIgnoreCase(code_text, name))
            {
                authority = 'E';
                code = system_code;
                return true;
            }
        }
    }
    if (equalsIgnoreCase(authority_name, "EPSG"))
        authority = 'E';
    else if (equalsIgnoreCase(authority_name, "ESRI"))
        authority = 'S';
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Unknown authority `{}` of the coordinate reference system `{}`: only the codes of EPSG and ESRI are known",
            authority_name, text);
    if (!parseCode(code_text, code))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse the code of the coordinate reference system `{}`", text);
    return true;
}

bool isGeographicProjectionName(std::string_view name)
{
    return name == "longlat" || name == "latlong" || name == "lonlat" || name == "latlon";
}

void checkLatitudeParameter(const ProjectionParameters & parameters, std::string_view key)
{
    if (parameters.has(key) && std::fabs(parameters.angle(key)) > HALF_PI)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Invalid value of the parameter `{}` of a projection: `{}`, the latitude must be within 90 degrees", key, parameters.get(key));
}

/// Builds a system from the parameters of a PROJ string. For a built-in system the ellipsoids and the datum are given,
/// and the parameters are the ones of the conversion.
void buildSystem(
    const ProjectionParameters & parameters,
    const ProjectionEllipsoid * projection_ellipsoid,
    const ProjectionEllipsoid * datum_ellipsoid,
    const ProjectionDatum * datum,
    System & system)
{
    parameters.checkAllKnown();
    if (!parameters.has("proj"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The definition of a coordinate reference system has no projection (`+proj=...`): `{}`", parameters.text());
    const std::string_view name = parameters.get("proj");

    ProjectionEllipsoid ellipsoid;
    if (datum)
    {
        ellipsoid = *projection_ellipsoid;
        system.ellipsoid = *datum_ellipsoid;
        system.datum = *datum;
    }
    else
    {
        resolveProjectionEllipsoidAndDatum(parameters, ellipsoid, system.datum);
        system.ellipsoid = ellipsoid;
    }

    system.pm = resolveProjectionPrimeMeridian(parameters);
    system.over = parameters.flag("over");

    if (parameters.has("axis"))
    {
        const std::string_view axis = parameters.get("axis");
        bool valid = axis.size() == 3;
        int horizontal = 0;
        int vertical = 0;
        int up = 0;
        for (const char c : axis)
        {
            if (c == 'e' || c == 'w')
                ++horizontal;
            else if (c == 'n' || c == 's')
                ++vertical;
            else if (c == 'u' || c == 'd')
                ++up;
            else
                valid = false;
        }
        /// The third axis is the vertical one.
        if (!valid || horizontal != 1 || vertical != 1 || up != 1 || !(axis[2] == 'u' || axis[2] == 'd'))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid value of the parameter `axis` of a projection: `{}`, must be three letters such as `enu` or `wsu`", axis);
        /// The coordinates come in the order of the axes, except that PostGIS turns the northing and the easting
        /// into the easting and the northing.
        system.sign_x = axis.contains('w') ? -1 : 1;
        system.sign_y = axis.contains('s') ? -1 : 1;
        const size_t vertical_position = axis.find_first_of("ns");
        const size_t horizontal_position = axis.find_first_of("ew");
        system.swap_axes = vertical_position < horizontal_position && !(axis[0] == 'n' && axis[1] == 'e');
        system.custom_axis = system.swap_axes || system.sign_x < 0 || system.sign_y < 0;
    }

    if (parameters.has("type") && parameters.get("type") != "crs")
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Invalid value of the parameter `type` in the definition of a coordinate reference system: `{}`, must be `crs`",
            parameters.get("type"));

    /// The unit is checked for geographic coordinates too, although they are always in degrees.
    system.to_meter = resolveProjectionUnits(parameters);

    if (isGeographicProjectionName(name))
    {
        system.geographic = true;
        /// PROJ counts the longitudes of `+proj=longlat +lon_0=...` from that meridian.
        system.lon_0 = parameters.angle("lon_0");
        /// PostGIS then reads the axes in another way: it ignores the directions and swaps the coordinates for some orders.
        if (parameters.has("lon_0") && parameters.has("axis") && parameters.get("axis") != "enu")
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The parameter `axis` is not supported together with `lon_0` for geographic coordinates: `{}`", parameters.text());
        return;
    }

    static constexpr std::string_view latitude_keys[] = {"lat_0", "lat_1", "lat_2", "lat_ts"};
    for (const std::string_view key : latitude_keys)
        checkLatitudeParameter(parameters, key);

    ProjectionSetup setup(parameters);
    setup.ellipsoid = ellipsoid;
    setup.lat_0 = parameters.angle("lat_0");
    setup.lon_0 = parameters.angle("lon_0");
    setup.k_0 = parameters.has("k_0") ? parameters.number("k_0") : parameters.number("k", 1.0);
    if (!(setup.k_0 > 0))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid scale factor of a projection (`+k_0`): {}, must be positive", setup.k_0);
    setup.x_0 = parameters.number("x_0");
    setup.y_0 = parameters.number("y_0");

    system.method = createProjectionMethod(name, setup);
    system.a = setup.ellipsoid.a;
    system.lon_0 = setup.lon_0;
    system.x_0 = setup.x_0;
    system.y_0 = setup.y_0;
}

void buildSystemByCode(Int64 code, char authority, bool check_authority, System & system)
{
    ProjectionBuiltinSystem builtin;
    String buffer;
    if (code <= 0 || code > std::numeric_limits<Int32>::max() || !findBuiltinProjection(code, builtin, buffer)
        || (check_authority && builtin.authority != authority))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Unknown coordinate reference system {}:{}: give it as a PROJ string", authority == 'S' ? "ESRI" : "EPSG", code);

    /// The conversion can ask for a sphere in place of the ellipsoid of the datum (`R_A`), so the ellipsoid of the projection
    /// is taken from both.
    String full(builtin.conversion);
    full += ' ';
    full += builtin.ellipsoid;
    const ProjectionEllipsoid projection_ellipsoid = parseProjectionEllipsoid(full);
    const ProjectionEllipsoid datum_ellipsoid = parseProjectionEllipsoid(builtin.ellipsoid);
    ProjectionDatum datum;
    if (builtin.datum_code != 0)
    {
        datum.kind = ProjectionDatumKind::Known;
        datum.code = builtin.datum_code;
    }
    for (size_t i = 0; i < 4; ++i)
        datum.area[i] = builtin.area[i];
    if (builtin.authority == 'E')
        datum.system = static_cast<Int32>(code);
    const ProjectionParameters parameters(builtin.conversion);
    buildSystem(parameters, &projection_ellipsoid, &datum_ellipsoid, &datum, system);
    system.code = code;
    system.description = (builtin.authority == 'S' ? "ESRI:" : "EPSG:") + std::to_string(code);
}

void buildSystemBySRID(Int64 srid, System & system)
{
    buildSystemByCode(srid, 'E', false, system);
}

/// A definition is a parameter of a transformation and not its data, and it is short. The limit keeps what is done
/// with a definition small: it is quoted in the messages of the errors, its parameters are searched one by one,
/// and the transformations that a thread has built are kept with their definitions.
constexpr size_t max_definition_size = 4096;

void buildSystemByText(std::string_view definition, System & system)
{
    if (definition.size() > max_definition_size)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The definition of a coordinate reference system is {} bytes long, it must be at most {} bytes",
            definition.size(), max_definition_size);

    const std::string_view text = trim(definition);
    if (text.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The definition of a coordinate reference system is empty");

    char authority = 'E';
    Int64 code = 0;
    if (parseAuthorityCode(text, authority, code))
    {
        buildSystemByCode(code, authority, true, system);
        return;
    }

    if (!text.contains("proj="))
    {
        if (text.front() == '{' || text.contains('['))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "A coordinate reference system in the form of WKT or PROJJSON is not supported: "
                "give an EPSG code such as `EPSG:4326` or a PROJ string such as `+proj=utm +zone=33 +datum=WGS84`");
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot parse the definition of a coordinate reference system `{}`: "
            "expected an EPSG code such as `EPSG:4326` or a PROJ string such as `+proj=utm +zone=33 +datum=WGS84`",
            text.substr(0, 200));
    }

    const ProjectionParameters parameters(text);
    buildSystem(parameters, nullptr, nullptr, nullptr, system);
    system.description = String(text.substr(0, 200));
}

constexpr size_t chunk_size = 128;

/// The image of a point of an area of use (the longitude from Greenwich and the latitude in degrees, taken on the ellipsoid
/// of the system) in the coordinates of a projected system as they are given to a transformation.
/// Returns false if there is none.
bool projectAreaPoint(const System & system, Float64 & x, Float64 & y)
{
    Float64 lam = (x * DEG_TO_RAD - system.pm) - system.lon_0;
    if (!system.over)
        lam = wrapLongitude(lam);
    Point point{lam, std::clamp(y * DEG_TO_RAD, -HALF_PI, HALF_PI)};
    if (system.method->forward(&point, 1) != 1 || !std::isfinite(point.x) || !std::isfinite(point.y))
        return false;
    const Float64 fr_meter = 1 / system.to_meter;
    const Float64 easting = system.sign_x * (fr_meter * (system.a * point.x + system.x_0));
    const Float64 northing = system.sign_y * (fr_meter * (system.a * point.y + system.y_0));
    x = system.swap_axes ? northing : easting;
    y = system.swap_axes ? easting : northing;
    return true;
}

[[noreturn]] void throwOutside(const Point & point, const System & system, bool forward)
{
    if (forward)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot transform the point ({}, {}) to the coordinate reference system `{}`: it is outside the domain of the projection",
            point.x, point.y, system.description);
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Cannot transform the point ({}, {}) from the coordinate reference system `{}`: it is outside the range of the projection",
        point.x, point.y, system.description);
}

}

struct CoordinateTransformation::Impl
{
    System source;
    System target;
    ProjectionDatumShift shift;
    bool identity = false;

    void finish(bool same_definition)
    {
        /// PROJ tests the areas of use of the datum transformations in the coordinates of the source system.
        ProjectionDatumShift::Projector source_projector;
        ProjectionDatumShift::Projector target_projector;
        if (!source.geographic)
            source_projector = [this](Float64 & x, Float64 & y) { return projectAreaPoint(source, x, y); };
        if (!target.geographic)
            target_projector = [this](Float64 & x, Float64 & y) { return projectAreaPoint(target, x, y); };
        shift = ProjectionDatumShift(
            source.datum, source.ellipsoid, source_projector, target.datum, target.ellipsoid, target_projector);
        identity = same_definition
            || (source.code >= 0 && source.code == target.code)
            || (source.geographic && target.geographic && !shift.isNeeded() && source.pm == target.pm
                && source.lon_0 == 0 && target.lon_0 == 0 && !source.custom_axis && !target.custom_axis);
    }

    /// The longitude from Greenwich in radians of a longitude in degrees of a geographic source system, after its axes,
    /// as `sourceToGeographic` makes it, but reduced by whole turns exactly in degrees first. Converted to radians,
    /// a longitude of very many turns has lost its precision: 360000000000719 degrees, which is -1 degree, is 1.4 km away.
    [[nodiscard]] Float64 reducedSourceLongitude(Float64 longitude) const
    {
        Float64 lam = reduceLongitudeDegrees(longitude) * DEG_TO_RAD + source.pm;
        if (source.lon_0 != 0 || source.pm != 0)
        {
            lam += source.lon_0;
            if (!source.over)
                lam = wrapLongitude(lam);
        }
        return lam;
    }

    /// Projected coordinates of the source system to its longitude from Greenwich and latitude in radians.
    void sourceToGeographic(Point * buffer, size_t count, const bool * special, const Point * original) const
    {
        const System & system = source;
        if (system.geographic)
        {
            for (size_t i = 0; i < count; ++i)
            {
                buffer[i].x = buffer[i].x * DEG_TO_RAD + system.pm;
                buffer[i].y = buffer[i].y * DEG_TO_RAD;
            }
            /// A system whose longitudes are not counted from Greenwich is a step of its own in PROJ, which brings
            /// the longitude from Greenwich to one turn: 180 degrees east of Paris are 177.66 degrees west of Greenwich.
            if (system.lon_0 != 0 || system.pm != 0)
            {
                for (size_t i = 0; i < count; ++i)
                {
                    const Float64 lam = buffer[i].x + system.lon_0;
                    buffer[i].x = system.over ? lam : wrapLongitude(lam);
                }
            }
            return;
        }

        const Float64 ra = 1 / system.a;
        for (size_t i = 0; i < count; ++i)
        {
            buffer[i].x = (system.to_meter * buffer[i].x - system.x_0) * ra;
            buffer[i].y = (system.to_meter * buffer[i].y - system.y_0) * ra;
        }
        size_t start = 0;
        while (start < count)
        {
            const size_t failed = start + system.method->inverse(buffer + start, count - start);
            if (failed >= count)
                break;
            if (!special[failed])
                throwOutside(original[failed], system, false);
            buffer[failed] = Point{0, 0};
            start = failed + 1;
        }
        for (size_t i = 0; i < count; ++i)
        {
            const Float64 lam = buffer[i].x + system.pm + system.lon_0;
            buffer[i].x = system.over ? lam : wrapLongitude(lam);
        }
    }

    /// The longitude from Greenwich and the latitude in radians to the coordinates of the target system.
    void geographicToTarget(Point * buffer, size_t count, const bool * special, const Point * original) const
    {
        const System & system = target;
        if (system.geographic)
        {
            /// The same step on the way to such a system: the longitude from its meridian is brought to one turn.
            if (system.lon_0 != 0 || system.pm != 0)
            {
                for (size_t i = 0; i < count; ++i)
                {
                    const Float64 lam = (buffer[i].x - system.pm) - system.lon_0;
                    buffer[i].x = (system.over ? lam : wrapLongitude(lam)) + system.pm;
                }
            }
            for (size_t i = 0; i < count; ++i)
            {
                buffer[i].x = (buffer[i].x - system.pm) * RAD_TO_DEG;
                buffer[i].y = buffer[i].y * RAD_TO_DEG;
            }
            return;
        }

        /// The limits of PROJ: a latitude beyond a pole by more than a rounding error, a longitude beyond 10 radians.
        bool invalid = false;
        for (size_t i = 0; i < count; ++i)
            invalid |= !(std::fabs(buffer[i].y) - HALF_PI <= 1e-12) || !(std::fabs(buffer[i].x) <= 10);
        if (invalid)
        {
            for (size_t i = 0; i < count; ++i)
                if (!special[i] && (!(std::fabs(buffer[i].y) - HALF_PI <= 1e-12) || !(std::fabs(buffer[i].x) <= 10)))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Cannot transform the point ({}, {}) to the coordinate reference system `{}`: "
                        "the latitude or the longitude is out of range",
                        original[i].x, original[i].y, system.description);
        }

        for (size_t i = 0; i < count; ++i)
        {
            const Float64 phi = std::clamp(buffer[i].y, -HALF_PI, HALF_PI);
            Float64 lam = buffer[i].x;
            if (!system.over)
                lam = wrapLongitude(lam);
            lam = (lam - system.pm) - system.lon_0;
            if (!system.over)
                lam = wrapLongitude(lam);
            buffer[i].x = lam;
            buffer[i].y = phi;
        }
        size_t start = 0;
        while (start < count)
        {
            const size_t failed = start + system.method->forward(buffer + start, count - start);
            if (failed >= count)
                break;
            if (!special[failed])
                throwOutside(original[failed], system, true);
            buffer[failed] = Point{0, 0};
            start = failed + 1;
        }
        const Float64 fr_meter = 1 / system.to_meter;
        for (size_t i = 0; i < count; ++i)
        {
            buffer[i].x = fr_meter * (system.a * buffer[i].x + system.x_0);
            buffer[i].y = fr_meter * (system.a * buffer[i].y + system.y_0);
        }
    }

    static Point specialResult(const Point & point)
    {
        /// What PostGIS gives for a point that is not finite.
        if (std::isnan(point.x) || std::isnan(point.y))
            return Point{std::numeric_limits<Float64>::quiet_NaN(), std::numeric_limits<Float64>::quiet_NaN()};
        return Point{std::numeric_limits<Float64>::infinity(), std::numeric_limits<Float64>::infinity()};
    }

    /// Between two geographic systems with the longitudes from Greenwich a point that the datum shift leaves alone
    /// must stay as it is, bit by bit: such systems are no steps in PROJ, so a longitude of 500 degrees stays one.
    void runGeographic(Point * points, size_t count) const
    {
        for (size_t i = 0; i < count; ++i)
        {
            checkInterruptAtStep(i);
            Point & point = points[i];
            if (!(std::isfinite(point.x) && std::isfinite(point.y)))
            {
                point = specialResult(point);
                continue;
            }
            Float64 lam = point.x * DEG_TO_RAD;
            Float64 phi = point.y * DEG_TO_RAD;
            if (shift.apply(lam, phi, point.x, point.y))
            {
                point.x = lam * RAD_TO_DEG;
                point.y = phi * RAD_TO_DEG;
            }
        }
    }

    void run(Point * points, size_t count) const
    {
        if (identity)
            return;
        if (source.geographic && target.geographic && !source.custom_axis && !target.custom_axis
            && source.lon_0 == 0 && target.lon_0 == 0 && source.pm == 0 && target.pm == 0)
        {
            runGeographic(points, count);
            return;
        }

        Point buffer[chunk_size];
        bool special[chunk_size];
        /// The points that are transformed between the two projected systems in their own coordinates, with their images.
        Point planar[chunk_size];
        bool is_planar[chunk_size];
        const bool has_planar = shift.hasPlanar();
        const bool shift_needed = shift.isNeeded();
        /// The areas of the datum transformations are tested against the coordinates as they are given, except for
        /// geographic coordinates that are not the plain longitude from Greenwich and latitude.
        const bool test_given = !source.geographic || (source.pm == 0 && source.lon_0 == 0 && !source.custom_axis);
        for (size_t offset = 0; offset < count; offset += chunk_size)
        {
            const size_t size = std::min(chunk_size, count - offset);
            checkInterrupt(size);
            Point * chunk = points + offset;
            bool any_special = false;
            for (size_t i = 0; i < size; ++i)
            {
                const bool finite = std::isfinite(chunk[i].x) && std::isfinite(chunk[i].y);
                special[i] = !finite;
                any_special |= !finite;
                buffer[i] = finite ? chunk[i] : Point{0, 0};
            }
            if (has_planar)
            {
                for (size_t i = 0; i < size; ++i)
                {
                    is_planar[i] = !special[i] && shift.applyPlanar(chunk[i].x, chunk[i].y, planar[i].x, planar[i].y);
                    if (is_planar[i])
                    {
                        /// Such a point does not go through the projections, so it cannot be outside of their domains.
                        special[i] = true;
                        any_special = true;
                        buffer[i] = Point{0, 0};
                    }
                }
            }
            if (source.custom_axis)
            {
                for (size_t i = 0; i < size; ++i)
                {
                    const Point point = buffer[i];
                    buffer[i].x = source.sign_x * (source.swap_axes ? point.y : point.x);
                    buffer[i].y = source.sign_y * (source.swap_axes ? point.x : point.y);
                }
            }

            /// The longitudes in degrees of a geographic source after its axes, for the datum shift.
            Float64 given_longitude[chunk_size];
            const bool reduce_given = shift_needed && !test_given && source.geographic;
            if (reduce_given)
            {
                for (size_t i = 0; i < size; ++i)
                    given_longitude[i] = buffer[i].x;
            }
            sourceToGeographic(buffer, size, special, chunk);
            if (any_special)
            {
                for (size_t i = 0; i < size; ++i)
                    if (special[i])
                        buffer[i] = Point{0, 0};
            }
            if (shift_needed)
            {
                for (size_t i = 0; i < size; ++i)
                {
                    if (special[i])
                        continue;
                    if (test_given)
                        shift.apply(buffer[i].x, buffer[i].y, chunk[i].x, chunk[i].y);
                    else if (reduce_given)
                    {
                        /// The longitude stays as it is given, in its turn, where no transformation applies to it.
                        Float64 lam = reducedSourceLongitude(given_longitude[i]);
                        Float64 phi = buffer[i].y;
                        if (shift.apply(lam, phi, lam * RAD_TO_DEG, phi * RAD_TO_DEG))
                            buffer[i] = Point{lam, phi};
                    }
                    else
                        shift.apply(buffer[i].x, buffer[i].y, buffer[i].x * RAD_TO_DEG, buffer[i].y * RAD_TO_DEG);
                }
            }
            geographicToTarget(buffer, size, special, chunk);
            if (target.custom_axis)
            {
                for (size_t i = 0; i < size; ++i)
                {
                    const Float64 easting = target.sign_x * buffer[i].x;
                    const Float64 northing = target.sign_y * buffer[i].y;
                    buffer[i].x = target.swap_axes ? northing : easting;
                    buffer[i].y = target.swap_axes ? easting : northing;
                }
            }

            if (any_special)
            {
                for (size_t i = 0; i < size; ++i)
                {
                    if (has_planar && is_planar[i])
                        chunk[i] = planar[i];
                    else
                        chunk[i] = special[i] ? specialResult(chunk[i]) : buffer[i];
                }
            }
            else
            {
                for (size_t i = 0; i < size; ++i)
                    chunk[i] = buffer[i];
            }
        }
    }
};

CoordinateTransformation::CoordinateTransformation(std::string_view from, std::string_view to) : impl(std::make_unique<Impl>())
{
    buildSystemByText(from, impl->source);
    buildSystemByText(to, impl->target);
    impl->finish(trim(from) == trim(to));
}

CoordinateTransformation::CoordinateTransformation(Int64 from_srid, Int64 to_srid) : impl(std::make_unique<Impl>())
{
    buildSystemBySRID(from_srid, impl->source);
    buildSystemBySRID(to_srid, impl->target);
    impl->finish(from_srid == to_srid);
}

CoordinateTransformation::CoordinateTransformation(std::string_view from, Int64 to_srid) : impl(std::make_unique<Impl>())
{
    buildSystemByText(from, impl->source);
    buildSystemBySRID(to_srid, impl->target);
    impl->finish(false);
}

CoordinateTransformation::CoordinateTransformation(Int64 from_srid, std::string_view to) : impl(std::make_unique<Impl>())
{
    buildSystemBySRID(from_srid, impl->source);
    buildSystemByText(to, impl->target);
    impl->finish(false);
}

CoordinateTransformation::CoordinateTransformation(CoordinateTransformation &&) noexcept = default;
CoordinateTransformation & CoordinateTransformation::operator=(CoordinateTransformation &&) noexcept = default;
CoordinateTransformation::~CoordinateTransformation() = default;

bool CoordinateTransformation::isIdentity() const
{
    return impl->identity;
}

void CoordinateTransformation::apply(Point & point) const
{
    impl->run(&point, 1);
}

void CoordinateTransformation::apply(std::span<Point> points) const
{
    impl->run(points.data(), points.size());
}

namespace
{

/// The last transformations of the thread. Building one parses the definitions and computes the constants of the projections,
/// which costs as much as transforming a hundred points, and a query calls `transform` with the same systems for every row.
struct CachedTransformation
{
    bool from_is_srid = false;
    bool to_is_srid = false;
    Int64 from_srid = 0;
    Int64 to_srid = 0;
    String from;
    String to;
    std::unique_ptr<CoordinateTransformation> transformation;
};

constexpr size_t cache_size = 4;

struct TransformationCache
{
    CachedTransformation slots[cache_size];
    size_t next = 0;
};

const CoordinateTransformation & cachedTransformation(
    bool from_is_srid, Int64 from_srid, std::string_view from, bool to_is_srid, Int64 to_srid, std::string_view to)
{
    static thread_local TransformationCache cache;
    for (const CachedTransformation & slot : cache.slots)
    {
        if (slot.transformation && slot.from_is_srid == from_is_srid && slot.to_is_srid == to_is_srid
            && (from_is_srid ? slot.from_srid == from_srid : slot.from == from)
            && (to_is_srid ? slot.to_srid == to_srid : slot.to == to))
            return *slot.transformation;
    }

    std::unique_ptr<CoordinateTransformation> transformation;
    if (from_is_srid && to_is_srid)
        transformation = std::make_unique<CoordinateTransformation>(from_srid, to_srid);
    else if (from_is_srid)
        transformation = std::make_unique<CoordinateTransformation>(from_srid, to);
    else if (to_is_srid)
        transformation = std::make_unique<CoordinateTransformation>(from, to_srid);
    else
        transformation = std::make_unique<CoordinateTransformation>(from, to);

    CachedTransformation fresh;
    fresh.from_is_srid = from_is_srid;
    fresh.to_is_srid = to_is_srid;
    fresh.from_srid = from_srid;
    fresh.to_srid = to_srid;
    fresh.from = String(from);
    fresh.to = String(to);
    fresh.transformation = std::move(transformation);

    CachedTransformation & slot = cache.slots[cache.next];
    cache.next = (cache.next + 1) % cache_size;
    slot = std::move(fresh);
    return *slot.transformation;
}

void transformWith(const CoordinateTransformation & transformation, const GeometryView & geometry, Geometry & result)
{
    result.assign(geometry);
    transformation.apply(std::span<Point>(result.points.data(), result.points.size()));
}

}

void transform(const GeometryView & geometry, std::string_view from, std::string_view to, Geometry & result)
{
    transformWith(cachedTransformation(false, 0, from, false, 0, to), geometry, result);
}

void transform(const GeometryView & geometry, Int64 from_srid, Int64 to_srid, Geometry & result)
{
    transformWith(cachedTransformation(true, from_srid, {}, true, to_srid, {}), geometry, result);
}

void transform(const GeometryView & geometry, std::string_view from, Int64 to_srid, Geometry & result)
{
    transformWith(cachedTransformation(false, 0, from, true, to_srid, {}), geometry, result);
}

void transform(const GeometryView & geometry, Int64 from_srid, std::string_view to, Geometry & result)
{
    transformWith(cachedTransformation(true, from_srid, {}, false, 0, to), geometry, result);
}

bool isGeographicCoordinateSystem(Int64 srid)
{
    System system;
    buildSystemBySRID(srid, system);
    return system.geographic;
}

void listCoordinateSystems(Vector<Int64> & srids)
{
    listBuiltinProjections(srids);
}

void listProjections(Vector<std::string_view> & names)
{
    listProjectionMethods(names);
}

}

}
