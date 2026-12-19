#include <Common/Geometry/ProjectionDefinition.h>
#include <Common/Geometry/ProjectionTables.h>

#include <fmt/format.h>

#include <algorithm>

/// Coordinate reference systems by their codes: the families whose members are computed from the code
/// (the zones of UTM of the world datums), and the built-in table.

namespace DB::Geo
{

namespace
{

/// The zones of the Universal Transverse Mercator projection of a datum: the code of the first zone,
/// the range of the zones, the hemisphere, the geographic system of the datum.
struct UTMFamily
{
    Int32 first_code;
    Int32 first_zone;
    Int32 last_zone;
    bool south;
    Int32 datum_code;
};

constexpr UTMFamily utm_families[] =
{
    /// WGS 84, WGS 72, WGS 72BE.
    {32601, 1, 60, false, 4326},
    {32701, 1, 60, true, 4326},
    {32201, 1, 60, false, 4322},
    {32301, 1, 60, true, 4322},
    {32401, 1, 60, false, 4324},
    {32501, 1, 60, true, 4324},
    /// The zones on the other datums (NAD83, ETRS89 and so on) are in the table: the transformation of such a datum
    /// depends on the area of use of the zone.
};

/// The areas of use are the ones of the registry (the generator of the tables checks that): the choice of
/// a transformation between two datums depends on the areas of use of the two systems.
bool findFamily(Int64 code, Int32 & datum_code, String & conversion, Float64 (&area)[4])
{
    for (const UTMFamily & family : utm_families)
    {
        const Int64 zone = code - family.first_code + family.first_zone;
        if (zone >= family.first_zone && zone <= family.last_zone)
        {
            datum_code = family.datum_code;
            conversion = fmt::format("proj=utm zone={}{}", zone, family.south ? " south" : "");
            /// Six degrees of longitude, from the equator to 84 degrees north or to 80 degrees south.
            area[0] = -180 + 6 * static_cast<Float64>(zone - 1);
            area[1] = family.south ? -80 : 0;
            area[2] = area[0] + 6;
            area[3] = family.south ? 0 : 84;
            /// The only zone whose area is not so in the registry.
            if (code == 32629)
            {
                area[0] = -12.01;
                area[3] = 84.01;
            }
            return true;
        }
    }
    /// Universal Polar Stereographic.
    if (code == 32661 || code == 32761)
    {
        const bool north = code == 32661;
        datum_code = 4326;
        conversion = north ? "proj=ups" : "proj=ups south";
        area[0] = -180;
        area[1] = north ? 60 : -90;
        area[2] = 180;
        area[3] = north ? 90 : -60;
        return true;
    }
    return false;
}

}

const ProjectionDatumEntry * findProjectionDatum(Int32 code)
{
    const std::span<const ProjectionDatumEntry> datums = builtinProjectionDatums();
    const auto it = std::lower_bound(datums.begin(), datums.end(), code,
        [](const ProjectionDatumEntry & entry, Int32 value) { return entry.code < value; });
    if (it == datums.end() || it->code != code)
        return nullptr;
    return &*it;
}

std::string_view findBuiltinDatumEllipsoid(Int32 datum_code)
{
    const ProjectionDatumEntry * entry = findProjectionDatum(datum_code);
    return entry ? entry->ellipsoid : std::string_view();
}

bool findBuiltinProjection(Int64 code, ProjectionBuiltinSystem & result, String & buffer)
{
    Int32 datum_code = 0;
    if (findFamily(code, datum_code, buffer, result.area))
    {
        result.conversion = buffer;
        result.datum_code = datum_code;
        result.authority = 'E';
        result.ellipsoid = findBuiltinDatumEllipsoid(datum_code);
        return !result.ellipsoid.empty();
    }

    const std::span<const ProjectionCodeEntry> codes = builtinProjectionCodes();
    const auto it = std::lower_bound(codes.begin(), codes.end(), code,
        [](const ProjectionCodeEntry & entry, Int64 value) { return entry.code < value; });
    if (it == codes.end() || it->code != code)
        return false;
    result.conversion = builtinProjectionConversions()[it->conversion];
    result.datum_code = it->datum_code;
    result.authority = it->authority;
    const std::span<const ProjectionExtent> extents = builtinProjectionExtents();
    if (it->extent < extents.size())
    {
        const ProjectionExtent & extent = extents[it->extent];
        result.area[0] = extent.west;
        result.area[1] = extent.south;
        result.area[2] = extent.east;
        result.area[3] = extent.north;
    }
    result.ellipsoid = findBuiltinDatumEllipsoid(it->datum_code);
    return !result.ellipsoid.empty();
}

void listBuiltinProjections(Vector<Int64> & codes)
{
    codes.clear();
    for (const UTMFamily & family : utm_families)
        for (Int32 zone = family.first_zone; zone <= family.last_zone; ++zone)
            codes.push_back(family.first_code + (zone - family.first_zone));
    codes.push_back(32661);
    codes.push_back(32761);
    for (const ProjectionCodeEntry & entry : builtinProjectionCodes())
        codes.push_back(entry.code);
    std::sort(codes.begin(), codes.end());
    codes.erase(std::unique(codes.begin(), codes.end()), codes.end());
}

}
