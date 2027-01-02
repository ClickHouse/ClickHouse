#include <Functions/geometryFunctions.h>

#include <Common/Exception.h>
#include <Common/Geometry/Formats.h>
#include <Common/Geometry/Projections.h>

/// `geometryTransform` (`ST_Transform` of PostGIS): the coordinates of a geometry in another coordinate reference system.

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// The values of the geometry data types do not keep a spatial reference identifier (SRID), so the main form
/// of the function takes both systems as arguments and returns a geometry of the type of its argument.
/// It is `Geo::transform`, which keeps the last transformations of the thread: the systems are the same in every row
/// of a usual query, and they are compared with the ones of the previous row instead of being parsed again.
template <typename From, typename To>
using TransformBetween = void (*)(const Geo::GeometryView &, From, To, Geo::Geometry &);

/// The forms of PostGIS that take the source system from the geometry need a geometry with an SRID:
/// a string with EWKT or EWKB.
[[noreturn]] void throwNoSRID()
{
    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "The geometry has no spatial reference identifier (SRID), so the coordinate reference system of its coordinates "
        "is not known. Give it as an argument, `geometryTransform(geometry, from, to)`, "
        "or set the SRID of the geometry: `geometryTransform(setSRID(geometry, from_srid), to)`");
}

/// The memory for the geometry that is returned as a string.
class TransformState : public GeometryFunctionState
{
public:
    Geo::Geometry transformed;
    Geo::Vector<Geo::Part> parts;
    /// The members of a collection.
    Geo::GeometryOrCollection members;
    Geo::Vector<Geo::Vector<Geo::Part>> member_parts;
    Geo::Vector<Geo::GeometryView> member_views;
};

/// The result has the SRID of the target system, so it is a string with EWKB, like the result of `setSRID`:
/// it can be given to `srid`, to `asEWKT`, and to this function again.
void transformToSRID(const Geo::CollectionView & geometry, GeometrySRID srid, Int64 to_srid, TransformState & state, String & result)
{
    if (srid.value <= 0)
        throwNoSRID();

    const Int64 from_srid = srid.value;
    if (!geometry.is_collection)
    {
        Geo::transform(geometry.members[0], from_srid, to_srid, state.transformed);

        /// The transformation is built only for a system that is known, and their codes are positive numbers of 32 bits.
        Geo::writeGeometryHexEWKB(state.transformed.view(state.parts), result, true, static_cast<Int32>(to_srid));
        return;
    }

    /// The members of a collection are transformed one by one.
    const size_t count = geometry.members.size();
    state.members.startCollection();
    for (const Geo::GeometryView & member : geometry.members)
    {
        Geo::checkInterrupt();
        Geo::transform(member, from_srid, to_srid, state.members.addMember(member.type));
    }
    if (state.member_parts.size() < count)
    {
        state.member_parts.resize(count);
        Geo::checkInterruptAfterPass(count);
    }
    state.member_views.clear();
    for (size_t i = 0; i < count; ++i)
    {
        Geo::checkInterrupt();
        Geo::pushBackWithInterrupt(state.member_views, state.members.members[i].view(state.member_parts[i]));
    }
    const Geo::CollectionView transformed{std::span<const Geo::GeometryView>(state.member_views.data(), count), true};
    Geo::writeCollectionHexEWKB(transformed, result, true, static_cast<Int32>(to_srid));
}

/// A definition has no identifier, so the result is a geometry without an SRID, as in PostGIS.
void transformToDefinition(const Geo::GeometryView & geometry, GeometrySRID srid, std::string_view to, Geo::Geometry & result)
{
    if (srid.value <= 0)
        throwNoSRID();

    const Int64 from_srid = srid.value;
    Geo::transform(geometry, from_srid, to, result);
}

}

REGISTER_FUNCTION(GeometryFunctionsProjection)
{
    /// Only the coordinates are changed: the rings are taken as they are stored, and the result has the points
    /// of the argument in the same lines, rings and polygons, so it is a geometry of the type of the argument.
    GeometryFunctionOptions same_type;
    same_type.correction = RingCorrection::None;
    same_type.result_kind_of_argument = 0;

    registerGeometryFunction<
        static_cast<TransformBetween<Int64, Int64>>(&Geo::transform),
        static_cast<TransformBetween<Int64, std::string_view>>(&Geo::transform),
        static_cast<TransformBetween<std::string_view, Int64>>(&Geo::transform),
        static_cast<TransformBetween<std::string_view, std::string_view>>(&Geo::transform),
        &transformToSRID,
        &transformToDefinition>(
        factory,
        "geometryTransform",
        geometryFunctionDocumentation(
            R"(
Returns a geometry with its coordinates converted from one coordinate reference system to another, the same as `ST_Transform` of PostGIS: for example, from the longitude and the latitude of WGS 84 (the SRID 4326) to the meters of Web Mercator (the SRID 3857) or of a UTM zone. The conversion is built into ClickHouse: it needs neither a library nor files of data.

The coordinates of a geographic system are the longitude and the latitude in degrees, in this order, and the ones of a projected system are the easting and the northing in the unit of the system, whatever the order of the axes in the definition of the system is. Only the points are converted: the structure of the geometry is not changed, a segment between two points stays one segment, the rings are not corrected, and an empty geometry is returned as it is. A point that a projection cannot show, such as a latitude above 90 degrees, is an exception.

There are three forms of the function:

- `geometryTransform(geometry, from, to)` converts from the system `from` to the system `to`. It is the form for the values of the geometry data types, which do not keep a spatial reference identifier (SRID), and the one to use for columns. If `geometry` is of a geometry data type, such as `Point` or `Polygon`, and no argument is `Nullable`, the result is of the same data type; otherwise it is of the type `Geometry`. The result has no SRID, and the SRID of a `String` argument is not looked at.
- `geometryTransform(geometry, to_srid)`, where `to_srid` is an integer, converts from the system of the SRID of the geometry. So `geometry` is a `String` with EWKT (`SRID=4326;POINT(2.35 48.85)`) or EWKB, such as the result of `setSRID`. The result is a `String` with the geometry in hexadecimal EWKB that has the SRID `to_srid`, like the result of `setSRID`: every function that takes a geometry takes it, `srid` returns its SRID, and it can be transformed again.
- `geometryTransform(geometry, to_definition)`, where `to_definition` is a `String`, converts from the system of the SRID of the geometry as well. The result is of the type `Geometry` and has no SRID.

The forms with two arguments throw an exception if the geometry has no SRID.

A coordinate reference system is one of:

- An integer SRID: the code of the system in the EPSG registry, such as `4326` (WGS 84), `3857` (Web Mercator), `32633` (WGS 84 / UTM zone 33N), `2154` (Lambert-93 of France), `27700` (the British National Grid). 3461 systems are built in: 459 geographic and 3002 projected ones, of which 21 are systems of ESRI under their usual numbers (`54009` is the Mollweide projection). A code that is not built in is an exception: give such a system as a PROJ string.
- A `String` with a code: `EPSG:4326`, `ESRI:54009`, `urn:ogc:def:crs:EPSG::4326`, `http://www.opengis.net/def/crs/EPSG/0/4326`, `OGC:CRS84`.
- A `String` with a PROJ string, such as `+proj=utm +zone=33 +datum=WGS84` or `+proj=lcc +lat_1=49 +lat_2=44 +lat_0=46.5 +lon_0=3 +x_0=700000 +y_0=6600000 +ellps=GRS80`.

The projections of a PROJ string (`+proj`) are:

- the geographic coordinates: `longlat` (also `latlong`, `lonlat`, `latlon`);
- cylindrical: `merc` (Mercator), `webmerc` (Web Mercator), `tmerc` and `etmerc` (transverse Mercator), `utm` (Universal Transverse Mercator), `eqc` (equidistant cylindrical), `cea` (cylindrical equal-area), `mill` (Miller), `somerc` (Swiss oblique Mercator), `omerc` (Hotine oblique Mercator), `cass` (Cassini-Soldner);
- conic: `lcc` (Lambert conformal conic), `aea` (Albers equal-area), `eqdc` (equidistant conic), `poly` (American polyconic), `krovak` (Krovak);
- azimuthal: `laea` (Lambert azimuthal equal-area), `stere` (stereographic), `ups` (Universal Polar Stereographic), `sterea` (oblique stereographic), `gnom` (gnomonic, only of a sphere), `ortho` (orthographic), `aeqd` (azimuthal equidistant; of an ellipsoid only with the center at a pole);
- of the whole world: `sinu` (sinusoidal), `moll` (Mollweide), `robin` (Robinson), `eck4` (Eckert IV), `vandg` (van der Grinten), `eqearth` (Equal Earth);
- `nzmg` (New Zealand Map Grid).

The other parameters of a PROJ string are the ones of the ellipsoid (`+ellps`, `+a`, `+b`, `+rf`, `+f`, `+es`, `+e`, `+R`), of the datum (`+datum`, `+towgs84`), of the prime meridian (`+pm`), of the units and the axes (`+units`, `+to_meter`, `+axis`), and of the projection (`+lat_0`, `+lon_0`, `+lat_1`, `+lat_2`, `+lat_ts`, `+k_0`, `+x_0`, `+y_0`, `+zone`, `+south`, `+lonc`, `+alpha`, `+gamma`).

If the two systems have different datums, the coordinates are shifted from one datum to the other with the transformations of the EPSG registry that are given by parameters (the Helmert transformations of three and of seven parameters and the Molodensky-Badekas transformations of ten), or with `+towgs84` of a PROJ string. The transformation is chosen the way PostGIS chooses it:

- Between a datum and WGS 84 it is a transformation of the datum to WGS 84: 719 transformations of 472 datums are built in.
- Between two datums of the registry of which neither is WGS 84 it is a transformation of the registry between these two datums, for example between a national datum and ETRS89, or between NAD27 and NAD83. If the registry has none, it is two transformations through a third datum, such as WGS 84 or ETRS89. 1204 transformations between 542 geographic systems are built in for that.
- Between two projected systems for which the registry has a transformation in the plane (offsets of the coordinates or a similarity transformation) it is that transformation, without the projections: between TWD67 and TWD97 of Taiwan (the SRIDs 3828 and 3826) or between D48 and D96 of Slovenia (3912 and 3794), for example. 29 such transformations between six pairs of systems are built in.
- Between a system with `+towgs84` and another system it is through WGS 84.

Where the registry has several transformations, a point is shifted with the one whose area of use contains the point, the most accurate one if there are several, so different points of a geometry can be shifted with different transformations.

The transformations that are given by grids of shifts are not supported. For a datum whose precise transformation is a grid, the result is as accurate as the transformation by parameters is. Compared with the grids, it differs by up to 2.4 m for DHDN (Germany: the SRIDs 4314 and 31466 to 31469, for example), by about 5 m for NTF (France: 4275), by up to 24 m for NZGD49 (New Zealand: 4272 and 27200), and by about 1 m for RD/83 and PD/83 (Germany: 4745 and 4746).

The differences from `ST_Transform` of PostGIS:

- There are no grids of shifts. Between a built-in system and WGS 84 (also Web Mercator or a UTM zone of WGS 84) the coordinates are equal to the ones of PostGIS to less than a millimeter, and for most systems to less than a micrometer, except for the datums above whose transformation is a grid. A PROJ string with `+nadgrids` of a file is an exception.
- Between two datums of which neither is WGS 84 the coordinates are equal to the ones of PostGIS to less than a millimeter as well (measured on 3100 ordered pairs of systems, with points inside their areas of use and beyond them), with two exceptions. The first one is a pair with a datum above for which PostGIS has a grid: the difference is the same few meters inside the area of the grid, and it can be larger outside of it, where PostGIS with the grid does not look for other transformations (up to 600 m between NTF and RGF93 of France at points outside of France). The second one is GDA94 of Australia and WGS 84 (G1762) (the SRID 9057): PostGIS applies a transformation that depends on time there, which moves the points by about 120 m.
- A longitude with whole turns added to it is the same place for a transformation between two datums: the points with the longitudes -721, -1 and 719 are shifted alike, and the longitude of the result is in one turn, from -180 to 180. PostGIS does not shift a point with a longitude below -540, and returns an error for a longitude above 573 (10 radians) that it has a transformation for. A point that no transformation shifts keeps its longitude as it is given.
- The form with three arguments also takes an integer `from`, and its result never has an SRID, where PostGIS sets `to_srid`.
- `geometryTransform(geometry, to_definition)` throws an exception for a geometry without an SRID, where PostGIS returns `NULL`.
- An integer is the same system as `EPSG:n` in every form. In the forms where one system is an integer and the other one is a string, PostGIS takes for the integer the PROJ string of its table of systems, which has `+towgs84` for about 2100 of the built-in systems, and goes through WGS 84 with these parameters, so its own result differs from the one of its form with two integers: by more than a meter for about 380 systems when the string is `EPSG:4326` (by 363 m for the SRID 5175). This function returns the result of the form with two integers. A PROJ string with `+towgs84` gives the other one.
- A system in the form of WKT or PROJJSON, and a pipeline of PROJ (`+proj=pipeline`), are not accepted.
- A parameter of a PROJ string that is not known or not supported is an exception and is not ignored.
- A `String` with a system is at most 4096 bytes long. PostGIS has no limit of its length.
- PostGIS has a table of about 8500 systems, and 3461 of them, the ones in common use, are built in here. Another system, also one that a user adds to the table of PostGIS, is given as a PROJ string.
- The SRID 900913 is the system that PostGIS has under this number. It is not Web Mercator: its northing differs from the one of the SRID 3857 by up to 40 km.
)",
            "geometryTransform(geometry, from, to)\ngeometryTransform(geometry, to)",
            {{"geometry",
              "A geometry. For the forms with two arguments: a `String` with EWKT or EWKB that has an SRID.",
              {"Geometry", "String"}},
             {"from",
              "The coordinate reference system of the geometry: an SRID, or a `String` with a code (`EPSG:4326`) or with a PROJ string.",
              {"(U)Int*", "String"}},
             {"to", "The coordinate reference system of the result, given in the same way.", {"(U)Int*", "String"}}},
            {"The geometry in the coordinate reference system `to`. For `geometryTransform(geometry, to_srid)` it is a `String` with "
             "hexadecimal EWKB that has the SRID. For the other forms it is of the data type of `geometry`, or of the type `Geometry`.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon", "String"}},
            {{"From WGS 84 to Web Mercator",
              "SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 4326, 3857), 3)",
              "POINT(261845.706 6250564.35)"},
             {"A value of a geometry data type to a UTM zone",
              "WITH geometryTransform((13.405, 52.52)::Point, 4326, 32633) AS utm SELECT asText(utm, 3), toTypeName(utm)",
              "POINT(391779.259 5820072.159)\tPoint"},
             {"A projection that is given as a PROJ string",
              "SELECT asText(geometryTransform('LINESTRING(2.3522 48.8566,13.405 52.52)', 'EPSG:4326', "
              "'+proj=laea +lat_0=50 +lon_0=10 +datum=WGS84 +units=km'), 3)",
              "LINESTRING(-560.088 -98.689,231.101 285.625)"},
             {"A geometry with an SRID",
              "SELECT asEWKT(geometryTransform(setSRID('POINT(2.3522 48.8566)', 4326), 2154), 3) AS lambert93, "
              "asText(geometryTransform(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 2154), 4326), 6) AS back",
              "SRID=2154;POINT(652469.023 6862035.259)\tPOINT(2.3522 48.8566)"},
             {"Between two datums: from WGS 84 to the British National Grid",
              "SELECT asText(geometryTransform('POINT(-0.1276 51.5072)', 4326, 27700), 3)",
              "POINT(530043.195 180358.209)"}}),
        withCollections(same_type, GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "geometryTransform", {"ST_Transform"});
}

}
