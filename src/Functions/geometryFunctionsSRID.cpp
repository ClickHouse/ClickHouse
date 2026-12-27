#include <Functions/geometryFunctions.h>

#include <Common/Exception.h>
#include <Common/Geometry/Formats.h>

#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
}

namespace
{

/// The values of the geometry data types do not keep a spatial reference identifier, so a geometry with one
/// is a string with EWKB: every function takes it as a geometry, and the ones that need the identifier get it.
void setSRID(const Geo::CollectionView & geometry, Int64 srid, String & result)
{
    if (srid < std::numeric_limits<Int32>::min() || srid > std::numeric_limits<Int32>::max())
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "The spatial reference identifier {} is out of range", srid);

    Geo::writeCollectionHexEWKB(geometry, result, true, Geo::normalizeSRID(static_cast<Int32>(srid)));
}

Int64 getSRID(const Geo::CollectionView &, GeometrySRID srid)
{
    return srid.value;
}

}

REGISTER_FUNCTION(GeometryFunctionsSRID)
{
    /// The coordinates are only copied.
    GeometryFunctionOptions as_stored;
    as_stored.correction = RingCorrection::None;
    as_stored.check_finite = false;

    registerGeometryFunction<&setSRID>(
        factory,
        "setSRID",
        geometryFunctionDocumentation(
            R"(
Returns the geometry with the given spatial reference identifier (SRID), the same as `ST_SetSRID` of PostGIS. The coordinates are not changed: use `geometryTransform` to convert them to another spatial reference system.

The values of the geometry data types do not keep an SRID, so the result is a `String` with the geometry in hexadecimal EWKB, the form in which PostGIS shows a geometry.
Every function that takes a geometry takes such a string, and the functions that need the SRID, such as `geometryTransform`, `srid` and `asEWKT`, read it from the string.

An SRID that is zero or negative means that the spatial reference system is unknown, and the result has no SRID.
)",
            "setSRID(geometry, srid)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}, {"srid", "The spatial reference identifier, such as `4326`.", {"Int64"}}},
            {"The geometry with the SRID, in hexadecimal EWKB.", {"String"}},
            {{"A point in WGS 84", "SELECT setSRID('POINT(1 2)', 4326) AS ewkb, asEWKT(ewkb) AS ewkt",
              "0101000020E6100000000000000000F03F0000000000000040\tSRID=4326;POINT(1 2)"}}),
        as_stored);
    registerPostGISAliases(factory, "setSRID", {"ST_SetSRID"});

    registerGeometryFunction<&getSRID>(
        factory,
        "srid",
        geometryFunctionDocumentation(
            R"(
Returns the spatial reference identifier (SRID) of a geometry, the same as `ST_SRID` of PostGIS.

The values of the geometry data types do not keep an SRID, so only a geometry that is given as a `String` with EWKT (`SRID=4326;POINT(1 2)`) or EWKB, such as the result of `setSRID`, has one. The result for any other geometry is `0`: the spatial reference system is unknown.
)",
            "srid(geometry)",
            {{"geometry", "A geometry.", {"Geometry", "String"}}},
            {"The SRID, or `0` if the geometry has none.", {"Int64"}},
            {{"The SRID of EWKT", "SELECT srid('SRID=4326;POINT(1 2)') AS with_srid, srid('POINT(1 2)') AS without_srid", "4326\t0"}}),
        as_stored);
    registerPostGISAliases(factory, "srid", {"ST_SRID"});
}

}
