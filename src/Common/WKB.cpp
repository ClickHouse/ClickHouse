#include <array>
#include <bit>
#include <limits>
#include <memory>
#include <variant>
#include <Common/Exception.h>
#include <Common/WKB.h>
#include <Common/checkStackSize.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnVariant.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeCustomGeo.h>
#include <Functions/geometryConverters.h>
#include <base/types.h>

#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int LOGICAL_ERROR;
extern const int TOO_DEEP_RECURSION;
extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace
{

String getGeometricObjectTypeName(const GeometricObject & object)
{
    if (std::holds_alternative<Geo::Point>(object))
        return "Point";
    else if (std::holds_alternative<Geo::LineString>(object))
        return "LineString";
    else if (std::holds_alternative<Geo::MultiLineString>(object))
        return "MultiLineString";
    else if (std::holds_alternative<Geo::Polygon>(object))
        return "Polygon";
    else if (std::holds_alternative<Geo::MultiPolygon>(object))
        return "MultiPolygon";
    else if (std::holds_alternative<Geo::MultiPoint>(object))
        return "MultiPoint";
    else if (std::holds_alternative<Geo::GeometryCollection>(object))
        return "GeometryCollection";
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown geometric object");
}

UInt32 effectiveLimit(UInt32 max_element_count)
{
    if (max_element_count == 0 || max_element_count > MAX_WKB_GEOMETRY_ELEMENTS_HARD_LIMIT)
        return MAX_WKB_GEOMETRY_ELEMENTS_HARD_LIMIT;
    return max_element_count;
}

void checkCount(UInt32 count, UInt32 limit, const char * what)
{
    if (count > limit)
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many {} in WKB geometry: {} (limit: {})", what, count, limit);
}

}

inline Geo::Point readPointWKB(ReadBuffer & in_buffer, std::endian endian_to_read, UInt32 dimensions)
{
    Float64 x = 0;
    Float64 y = 0;
    readBinaryEndian(x, in_buffer, endian_to_read);
    readBinaryEndian(y, in_buffer, endian_to_read);
    for (UInt32 i = 2; i < dimensions; ++i)
    {
        Float64 ignored = 0;
        readBinaryEndian(ignored, in_buffer, endian_to_read);
    }
    return Geo::Point(x, y);
}

inline Geo::LineString readLineWKB(ReadBuffer & in_buffer, std::endian endian_to_read, UInt32 limit, UInt32 dimensions)
{
    UInt32 num_points = 0;
    readBinaryEndian(num_points, in_buffer, endian_to_read);
    checkCount(num_points, limit, "points");

    Geo::LineString line;
    line.reserve(num_points);

    for (UInt32 i = 0; i < num_points; ++i)
        line.push_back(readPointWKB(in_buffer, endian_to_read, dimensions));
    return line;
}

inline Geo::Ring readRingWKB(ReadBuffer & in_buffer, std::endian endian_to_read, UInt32 limit, UInt32 dimensions)
{
    UInt32 num_points = 0;
    readBinaryEndian(num_points, in_buffer, endian_to_read);
    checkCount(num_points, limit, "points");

    Geo::Ring ring;
    ring.reserve(num_points);

    for (UInt32 i = 0; i < num_points; ++i)
        ring.push_back(readPointWKB(in_buffer, endian_to_read, dimensions));
    return ring;
}

inline Geo::Polygon readPolygonWKB(ReadBuffer & in_buffer, std::endian endian_to_read, UInt32 limit, UInt32 dimensions)
{
    UInt32 num_rings = 0;
    readBinaryEndian(num_rings, in_buffer, endian_to_read);
    checkCount(num_rings, limit, "rings");

    Geo::Polygon polygon;
    if (num_rings > 1)
        polygon.inners.reserve(num_rings - 1);
    for (UInt32 i = 0; i < num_rings; ++i)
    {
        if (i == 0)
            polygon.outer = readRingWKB(in_buffer, endian_to_read, limit, dimensions);
        else
            polygon.inners.push_back(readRingWKB(in_buffer, endian_to_read, limit, dimensions));
    }
    return polygon;
}

namespace
{

struct WKBHeader
{
    std::endian endian = std::endian::little;
    /// The type code as written in the input, with the dimension flags or the ISO dimension offset.
    UInt32 raw_geometry_type = 0;
    /// The two-dimensional type code.
    UInt32 geometry_type = 0;
    /// The number of coordinates of a point: 2 (XY), 3 (XYZ or XYM) or 4 (XYZM).
    UInt32 dimensions = 2;
};

WKBHeader readHeaderWKB(ReadBuffer & in_buffer)
{
    char little_endian = 0;
    if (!in_buffer.read(little_endian) || (little_endian != 0 && little_endian != 1))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Error while reading WKB format: Incorrect first flag");

    WKBHeader header;
    header.endian = little_endian ? std::endian::little : std::endian::big;
    readBinaryEndian(header.raw_geometry_type, in_buffer, header.endian);

    const UInt32 geom_type = header.raw_geometry_type;
    constexpr UInt32 z_flag = 0x80000000;
    constexpr UInt32 m_flag = 0x40000000;
    constexpr UInt32 srid_flag = 0x20000000;
    UInt32 base_type = geom_type & ~(z_flag | m_flag | srid_flag);
    UInt32 dimensions = 2;
    if (geom_type & (z_flag | m_flag | srid_flag))
    {
        dimensions += bool(geom_type & z_flag) + bool(geom_type & m_flag);
        if (geom_type & srid_flag)
        {
            UInt32 srid = 0;
            readBinaryEndian(srid, in_buffer, header.endian);
        }
    }
    else
    {
        const UInt32 dimensional_type = base_type / 1000;
        if (dimensional_type > 3)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect geometry type {}", geom_type);
        dimensions += (dimensional_type == 3 ? 2 : dimensional_type != 0);
        base_type %= 1000;
    }

    header.geometry_type = base_type;
    header.dimensions = dimensions;
    return header;
}

GeometricObject readGeometryWKB(ReadBuffer & in_buffer, const WKBHeader & header, UInt32 limit);

/// Reads the members of a collection after its header and appends them to `collection`.
/// A member that is a collection is not stored as such: its members are appended instead.
void readGeometryCollectionMembersWKB(
    ReadBuffer & in_buffer, std::endian endian_to_read, UInt32 limit, size_t depth, Geo::GeometryCollection & collection)
{
    if (depth > Geo::MAX_GEOMETRY_COLLECTION_NESTING_DEPTH)
        throw Exception(
            ErrorCodes::TOO_DEEP_RECURSION,
            "Too deep nesting of geometry collections in WKB geometry (limit: {})",
            Geo::MAX_GEOMETRY_COLLECTION_NESTING_DEPTH);

    UInt32 num_geometries = 0;
    readBinaryEndian(num_geometries, in_buffer, endian_to_read);
    checkCount(num_geometries, limit, "geometries");

    /// No `reserve`: the number comes from the input, and the members are not of a fixed size.
    for (UInt32 i = 0; i < num_geometries; ++i)
    {
        auto header = readHeaderWKB(in_buffer);
        if (header.geometry_type == static_cast<UInt32>(WKBGeometry::GeometryCollection))
        {
            readGeometryCollectionMembersWKB(in_buffer, header.endian, limit, depth + 1, collection);
            continue;
        }

        /// The limit is for a single collection of the input, but the result must not be larger either.
        if (collection.size() >= limit)
            throw Exception(
                ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                "Too many geometries in WKB geometry: nested geometry collections have more than {} members in total",
                limit);

        std::visit(
            [&](auto && member)
            {
                if constexpr (std::is_same_v<std::decay_t<decltype(member)>, Geo::GeometryCollection>)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "A nested geometry collection must have been flattened");
                else
                    collection.emplace_back(std::forward<decltype(member)>(member));
            },
            readGeometryWKB(in_buffer, header, limit));
    }
}

}

GeometricObject parseWKBFormat(ReadBuffer & in_buffer, UInt32 max_element_count);

static Geo::MultiPoint readMultiPointWKB(ReadBuffer & in_buffer, std::endian endian_to_read, UInt32 limit)
{
    Geo::MultiPoint multipoint;

    UInt32 num_points = 0;
    readBinaryEndian(num_points, in_buffer, endian_to_read);
    checkCount(num_points, limit, "points");

    multipoint.reserve(num_points);
    for (UInt32 i = 0; i < num_points; ++i)
    {
        auto current_point = parseWKBFormat(in_buffer, limit);
        if (!std::holds_alternative<Geo::Point>(current_point))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "MultiPoint contains an internal type {} that differs from Point", getGeometricObjectTypeName(current_point));
        multipoint.push_back(std::get<Geo::Point>(current_point));
    }
    return multipoint;
}

static Geo::MultiLineString readMultiLineStringWKB(ReadBuffer & in_buffer, std::endian endian_to_read, UInt32 limit)
{
    Geo::MultiLineString multiline;

    UInt32 num_rings = 0;
    readBinaryEndian(num_rings, in_buffer, endian_to_read);
    checkCount(num_rings, limit, "line strings");

    multiline.reserve(num_rings);
    for (UInt32 i = 0; i < num_rings; ++i)
    {
        auto current_line = parseWKBFormat(in_buffer, limit);
        if (!std::holds_alternative<Geo::LineString>(current_line))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "MultiLineString contains an internal type {} that differs from LineString", getGeometricObjectTypeName(current_line));
        multiline.push_back(std::get<Geo::LineString>(current_line));
    }
    return multiline;
}

static Geo::MultiPolygon readMultiPolygonWKB(ReadBuffer & in_buffer, std::endian endian_to_read, UInt32 limit)
{
    Geo::MultiPolygon multipolygon;

    UInt32 num_polygons = 0;
    readBinaryEndian(num_polygons, in_buffer, endian_to_read);
    checkCount(num_polygons, limit, "polygons");

    multipolygon.reserve(num_polygons);
    for (UInt32 i = 0; i < num_polygons; ++i)
    {
        auto current_polygon = parseWKBFormat(in_buffer, limit);
        if (!std::holds_alternative<Geo::Polygon>(current_polygon))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "MultiPolygon contains an internal type {} that differs from Polygon", getGeometricObjectTypeName(current_polygon));
        multipolygon.push_back(std::get<Geo::Polygon>(current_polygon));
    }
    return multipolygon;
}

GeometricObject parseWKBFormat(ReadBuffer & in_buffer, UInt32 max_element_count)
{
    /// Multi* geometries contain nested geometries, and the nesting is not bounded by the element
    /// count checks: every level can hold a single element. Guard the recursion against a stack overflow.
    checkStackSize();

    return readGeometryWKB(in_buffer, readHeaderWKB(in_buffer), effectiveLimit(max_element_count));
}

namespace
{

GeometricObject readGeometryWKB(ReadBuffer & in_buffer, const WKBHeader & header, UInt32 limit)
{
    std::endian endian_to_read = header.endian;

    const UInt32 dimensions = header.dimensions;

    switch (static_cast<WKBGeometry>(header.geometry_type))
    {
        case WKBGeometry::Point:
            return readPointWKB(in_buffer, endian_to_read, dimensions);
        case WKBGeometry::LineString:
            return readLineWKB(in_buffer, endian_to_read, limit, dimensions);
        case WKBGeometry::Polygon:
            return readPolygonWKB(in_buffer, endian_to_read, limit, dimensions);
        case WKBGeometry::MultiPoint:
            return readMultiPointWKB(in_buffer, endian_to_read, limit);
        case WKBGeometry::MultiLineString:
            return readMultiLineStringWKB(in_buffer, endian_to_read, limit);
        case WKBGeometry::MultiPolygon:
            return readMultiPolygonWKB(in_buffer, endian_to_read, limit);
        case WKBGeometry::GeometryCollection:
        {
            Geo::GeometryCollection collection;
            readGeometryCollectionMembersWKB(in_buffer, endian_to_read, limit, 1, collection);
            return collection;
        }
    }
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect geometry type {}", header.raw_geometry_type);
}

}

static constexpr std::endian endian_for_dumping = std::endian::little;

String IWKBTransform::dumpObject(const IColumn & column, size_t row_num)
{
    Field field;
    column.get(row_num, field);
    return dumpObject(field);
}

void WKBPointTransform::dumpPointImpl(const Field & geo_object, WriteBuffer & buf)
{
    const auto & point = geo_object.safeGet<Tuple>();
    Float64 x = point[0].safeGet<Float64>();
    Float64 y = point[1].safeGet<Float64>();

    writeBinaryEndian<endian_for_dumping>(x, buf);
    writeBinaryEndian<endian_for_dumping>(y, buf);
}

String WKBPointTransform::dumpObject(const Field & geo_object)
{
    String result;
    WriteBufferFromString out_buffer(result);

    out_buffer.write(static_cast<UInt8>(endian_for_dumping == std::endian::little));
    UInt32 geom_type = static_cast<UInt32>(geometry_type);
    writeBinaryEndian<endian_for_dumping>(geom_type, out_buffer);

    dumpPointImpl(geo_object, out_buffer);
    return result;
}

String WKBLineStringTransform::dumpObject(const Field & geo_object)
{
    const auto & linestring = geo_object.safeGet<Array>();

    String result;
    WriteBufferFromString out_buffer(result);

    out_buffer.write(static_cast<UInt8>(endian_for_dumping == std::endian::little));
    UInt32 geom_type = static_cast<UInt32>(geometry_type);
    writeBinaryEndian<endian_for_dumping>(geom_type, out_buffer);

    UInt32 num_points = static_cast<UInt32>(linestring.size());
    writeBinaryEndian<endian_for_dumping>(num_points, out_buffer);

    for (const auto & field_point : linestring)
    {
        WKBPointTransform::dumpPointImpl(field_point, out_buffer);
    }

    return result;
}

String WKBPolygonTransform::dumpObject(const Field & geo_object)
{
    const auto & polygon = geo_object.safeGet<Array>();

    String result;
    WriteBufferFromString out_buffer(result);

    out_buffer.write(static_cast<UInt8>(endian_for_dumping == std::endian::little));
    UInt32 geom_type = static_cast<UInt32>(geometry_type);
    writeBinaryEndian<endian_for_dumping>(geom_type, out_buffer);

    // An empty polygon is stored as a single empty outer ring ([[]]). Emit zero rings
    // so the WKB matches the canonical empty-polygon encoding (010300000000000000).
    const bool is_empty = polygon.size() == 1 && polygon.front().safeGet<Array>().empty();

    UInt32 num_rings = is_empty ? 0 : static_cast<UInt32>(polygon.size());
    writeBinaryEndian<endian_for_dumping>(num_rings, out_buffer);

    if (is_empty)
        return result;

    for (const auto & field_ring : polygon)
    {
        const auto & ring = field_ring.safeGet<Array>();

        UInt32 num_points = static_cast<UInt32>(ring.size());
        writeBinaryEndian<endian_for_dumping>(num_points, out_buffer);

        for (const auto & field_point : ring)
        {
            WKBPointTransform::dumpPointImpl(field_point, out_buffer);
        }
    }

    return result;
}

static void dumpMultipleObjectImpl(
    const Field & geo_object,
    WKBGeometry geometry_type,
    WriteBuffer & out_buffer,
    std::shared_ptr<IWKBTransform> transform)
{
    const auto & multiobject = geo_object.safeGet<Array>();

    out_buffer.write(static_cast<UInt8>(endian_for_dumping == std::endian::little));
    UInt32 geom_type = static_cast<UInt32>(geometry_type);
    writeBinaryEndian<endian_for_dumping>(geom_type, out_buffer);

    UInt32 num_linestrings = static_cast<UInt32>(multiobject.size());
    writeBinaryEndian<endian_for_dumping>(num_linestrings, out_buffer);

    for (const auto & object : multiobject)
    {
        auto transformed_object = transform->dumpObject(object);
        for (auto byte : transformed_object)
            out_buffer.write(byte);
    }
}

String WKBMultiPointTransform::dumpObject(const Field & geo_object)
{
    String result;
    WriteBufferFromString out_buffer(result);
    auto transform = std::make_shared<WKBPointTransform>();

    dumpMultipleObjectImpl(geo_object, geometry_type, out_buffer, transform);
    return result;
}

String WKBMultiLineStringTransform::dumpObject(const Field & geo_object)
{
    String result;
    WriteBufferFromString out_buffer(result);
    auto transform = std::make_shared<WKBLineStringTransform>();

    dumpMultipleObjectImpl(geo_object, geometry_type, out_buffer, transform);
    return result;
}

String WKBMultiPolygonTransform::dumpObject(const Field & geo_object)
{
    String result;
    WriteBufferFromString out_buffer(result);
    auto transform = std::make_shared<WKBPolygonTransform>();

    dumpMultipleObjectImpl(geo_object, geometry_type, out_buffer, transform);
    return result;
}

String WKBGeometryCollectionTransform::dumpObject(const Field &)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "A geometry collection cannot be written as WKB from a Field");
}

String WKBGeometryCollectionTransform::dumpObject(const IColumn & column, size_t row_num)
{
    const auto & column_array = assert_cast<const ColumnArray &>(column);
    const auto & column_members = assert_cast<const ColumnVariant &>(column_array.getData());
    const auto & offsets = column_array.getOffsets();
    const size_t begin = offsets[static_cast<ssize_t>(row_num) - 1];
    const size_t end = offsets[row_num];

    /// The transforms of the members by their discriminators.
    WKBLineStringTransform line_string;
    WKBMultiLineStringTransform multi_line_string;
    WKBMultiPointTransform multi_point;
    WKBMultiPolygonTransform multi_polygon;
    WKBPointTransform point;
    WKBPolygonTransform polygon;
    std::array<IWKBTransform *, GEOMETRY_COLLECTION_NUM_MEMBER_TYPES> transforms{};
    transforms[static_cast<size_t>(GeometryCollectionMemberDiscriminator::LineString)] = &line_string;
    transforms[static_cast<size_t>(GeometryCollectionMemberDiscriminator::MultiLineString)] = &multi_line_string;
    transforms[static_cast<size_t>(GeometryCollectionMemberDiscriminator::MultiPoint)] = &multi_point;
    transforms[static_cast<size_t>(GeometryCollectionMemberDiscriminator::MultiPolygon)] = &multi_polygon;
    transforms[static_cast<size_t>(GeometryCollectionMemberDiscriminator::Point)] = &point;
    transforms[static_cast<size_t>(GeometryCollectionMemberDiscriminator::Polygon)] = &polygon;

    String result;
    WriteBufferFromString out_buffer(result);

    out_buffer.write(static_cast<UInt8>(endian_for_dumping == std::endian::little));
    UInt32 geom_type = static_cast<UInt32>(geometry_type);
    writeBinaryEndian<endian_for_dumping>(geom_type, out_buffer);

    if (end - begin > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many members in a geometry collection to write it as WKB: {}", end - begin);
    UInt32 num_geometries = static_cast<UInt32>(end - begin);
    writeBinaryEndian<endian_for_dumping>(num_geometries, out_buffer);

    for (size_t i = begin; i < end; ++i)
    {
        const auto discriminator = column_members.globalDiscriminatorAt(i);
        if (discriminator == ColumnVariant::NULL_DISCRIMINATOR)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A geometry collection with a NULL member cannot be written as WKB");
        if (discriminator >= transforms.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected discriminator {} of a member of a geometry collection", UInt32(discriminator));

        writeString(
            transforms[discriminator]->dumpObject(column_members.getVariantByGlobalDiscriminator(discriminator), column_members.offsetAt(i)),
            out_buffer);
    }

    out_buffer.finalize();
    return result;
}

}
