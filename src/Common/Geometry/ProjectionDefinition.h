#pragma once

#include <Common/Geometry/Types.h>

#include <string_view>

/** The definition of a coordinate reference system: what `ST_Transform` gets as an SRID or as a PROJ string.
  *
  * Internal to the projections (`Projections.h` is the public interface).
  */

namespace DB::Geo
{

/// An ellipsoid of revolution, or a sphere if `es == 0`.
struct ProjectionEllipsoid
{
    /// The semi-major axis in meters.
    Float64 a = 0;
    /// The semi-minor axis in meters.
    Float64 b = 0;
    /// The flattening.
    Float64 f = 0;
    /// The eccentricity and its square.
    Float64 e = 0;
    Float64 es = 0;
    /// The third flattening.
    Float64 n = 0;
    /// `1 - es` and its reciprocal.
    Float64 one_es = 1;
    Float64 rone_es = 1;

    [[nodiscard]] bool isSphere() const { return es == 0; }

    /// Fills the derived values from `a` and `es` (and from `f`, `e`, `b` if they are already set, as the parameters gave them).
    void finish();

    /// The same figure for the purposes of a datum shift: the same ellipsoid, or GRS 1980 and WGS 84,
    /// whose semi-minor axes differ by 0.1 mm.
    [[nodiscard]] bool isEquivalentTo(const ProjectionEllipsoid & other) const;
};

/// The parameters of a PROJ string (`+proj=utm +zone=33 +datum=WGS84`) as a list of keys and values.
/// The first occurrence of a key wins, as in PROJ. The values are views into the text, which must outlive the object.
class ProjectionParameters
{
public:
    explicit ProjectionParameters(std::string_view text);

    [[nodiscard]] bool has(std::string_view key) const;
    /// The value of the parameter; empty if there is none.
    [[nodiscard]] std::string_view get(std::string_view key) const;
    /// A number; `default_value` if the parameter is absent. Throws an exception if the value is not a finite number.
    [[nodiscard]] Float64 number(std::string_view key, Float64 default_value = 0) const;
    /// An angle in radians. The value is in degrees: `12.5`, `12d30'`, `12d30'15.5"N`, or in radians with the suffix `r`.
    [[nodiscard]] Float64 angle(std::string_view key, Float64 default_value = 0) const;
    [[nodiscard]] Int64 integer(std::string_view key, Int64 default_value = 0) const;
    /// A flag. The projections of PROJ read it as: present without a value, or with a value that starts with `t` or `T`;
    /// `f` or `F` switches it off; anything else is an exception. But some flags PostGIS (the model of coordinate reference
    /// systems of PROJ) reads itself, and those are set by their presence whatever the value: `+south=F` of `utm` is
    /// the southern hemisphere. Pass `set_by_presence` for them.
    [[nodiscard]] bool flag(std::string_view key, bool set_by_presence = false) const;

    /// Throws an exception if there is a parameter that the projections do not know: it could change the result.
    void checkAllKnown() const;

    [[nodiscard]] std::string_view text() const { return source; }

private:
    struct Item
    {
        std::string_view key;
        std::string_view value;
        bool has_value = false;
    };

    std::string_view source;
    Vector<Item> items;

    [[nodiscard]] const Item * find(std::string_view key) const;
};

/// Parses an angle of the form accepted by PROJ. Throws an exception if the text is not an angle.
Float64 parseProjectionAngle(std::string_view text, std::string_view parameter_name);

/// How a coordinate reference system is related to WGS 84.
enum class ProjectionDatumKind : UInt8
{
    /// Nothing is known (`+ellps=bessel` alone): its geographic coordinates are taken as the ones of the other system.
    Unknown,
    /// A datum of the built-in table (`+datum=NAD27`, `EPSG:27700`): the transformation depends on where the point is.
    Known,
    /// `+towgs84=...`: a Helmert transformation.
    ToWGS84,
    /// `+nadgrids=@null`: the geographic coordinates are the ones of WGS 84 (as in the definition of Web Mercator on a sphere).
    SameAsWGS84,
};

struct ProjectionDatum
{
    ProjectionDatumKind kind = ProjectionDatumKind::Unknown;
    /// For `Known`: the EPSG code of the geographic coordinate reference system of the datum (4267 for NAD27).
    Int32 code = 0;
    /// For `ToWGS84`: three translations in meters, three rotations in arc seconds (the position vector convention)
    /// and the scale correction in parts per million.
    Float64 to_wgs84[7] = {};
    /// The area of use of the coordinate reference system in degrees: west, south, east, north (west is greater than east
    /// if the area crosses the antimeridian). The whole world if it is not known, as for every PROJ string.
    /// The choice of the transformation of a `Known` datum depends on it.
    Float64 area[4] = {-180, -90, 180, 90};
    /// The EPSG code of the coordinate reference system itself if it was given by its code, 0 otherwise. The registry
    /// has transformations between two projected systems in their own coordinates, and PROJ finds them by these codes.
    Int32 system = 0;
};

/// The ellipsoid and the datum of a PROJ string: `+ellps`, `+a`, `+b`, `+rf`, `+f`, `+e`, `+es`, `+R`, `+R_A` and so on,
/// `+datum`, `+towgs84`, `+nadgrids`. Without any of them it is WGS 84, as in PROJ.
void resolveProjectionEllipsoidAndDatum(const ProjectionParameters & parameters, ProjectionEllipsoid & ellipsoid, ProjectionDatum & datum);

/// The ellipsoid of `ellps=GRS80` or `a=... rf=...` (the form of the built-in tables).
ProjectionEllipsoid parseProjectionEllipsoid(std::string_view text);

/// The length of the unit of the projected coordinates in meters: `+units` or `+to_meter`; 1 if there is neither.
Float64 resolveProjectionUnits(const ProjectionParameters & parameters);

/// The longitude of the prime meridian (`+pm`) east of Greenwich, in radians.
Float64 resolveProjectionPrimeMeridian(const ProjectionParameters & parameters);

/// A coordinate reference system that is found by its code or by the name of its datum.
struct ProjectionBuiltinSystem
{
    /// The PROJ string of the conversion (the projection and its parameters) or `proj=longlat`.
    std::string_view conversion;
    /// The ellipsoid as parameters of a PROJ string: `ellps=GRS80` or `a=... rf=...`.
    std::string_view ellipsoid;
    /// The code of the geographic system that carries the datum; 0 if the datum is unknown.
    Int32 datum_code = 0;
    /// 'E': the code is of the EPSG registry; 'S': of ESRI.
    char authority = 'E';
    /// The area of use in degrees: west, south, east, north. The whole world if it is not known.
    Float64 area[4] = {-180, -90, 180, 90};
};

/// Finds a coordinate reference system by its code: an EPSG code, or the code of the few systems of other authorities
/// that have SRIDs in PostGIS (ESRI:54009 and the like). `buffer` is the memory for the generated definitions.
bool findBuiltinProjection(Int64 code, ProjectionBuiltinSystem & result, String & buffer);

/// The ellipsoid of a datum of the built-in table as parameters of a PROJ string; empty if there is no such datum.
std::string_view findBuiltinDatumEllipsoid(Int32 datum_code);

/// The codes of all built-in coordinate reference systems, in increasing order (for tests and for the documentation).
void listBuiltinProjections(Vector<Int64> & codes);

}
