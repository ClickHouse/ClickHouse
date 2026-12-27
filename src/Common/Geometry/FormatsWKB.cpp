#include <Common/Geometry/Formats.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>

#include <bit>
#include <cmath>
#include <cstring>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int TOO_DEEP_RECURSION;
}

namespace Geo
{

namespace
{

/// The type codes of WKB.
constexpr UInt32 WKB_POINT = 1;
constexpr UInt32 WKB_LINESTRING = 2;
constexpr UInt32 WKB_POLYGON = 3;
constexpr UInt32 WKB_MULTIPOINT = 4;
constexpr UInt32 WKB_MULTILINESTRING = 5;
constexpr UInt32 WKB_MULTIPOLYGON = 6;
constexpr UInt32 WKB_GEOMETRYCOLLECTION = 7;
/// The curved types, a polyhedral surface, a TIN and a triangle: 8 .. 17.
constexpr UInt32 WKB_FIRST_UNSUPPORTED = 8;
constexpr UInt32 WKB_LAST_UNSUPPORTED = 17;

/// The flags of EWKB in the type code.
constexpr UInt32 EWKB_Z = 0x80000000;
constexpr UInt32 EWKB_M = 0x40000000;
constexpr UInt32 EWKB_SRID = 0x20000000;
/// This one once said that a bounding box follows; PostGIS ignores it.
constexpr UInt32 EWKB_IGNORED = 0x10000000;

/// NaN as PostGIS writes the coordinates of an empty point.
constexpr UInt64 EMPTY_POINT_COORDINATE = 0x7FF8000000000000ULL;

const char * typeName(UInt32 type)
{
    switch (type)
    {
        case WKB_POINT: return "Point";
        case WKB_LINESTRING: return "LineString";
        case WKB_POLYGON: return "Polygon";
        case WKB_MULTIPOINT: return "MultiPoint";
        case WKB_MULTILINESTRING: return "MultiLineString";
        case WKB_MULTIPOLYGON: return "MultiPolygon";
        case 7: return "GeometryCollection";
        case 8: return "CircularString";
        case 9: return "CompoundCurve";
        case 10: return "CurvePolygon";
        case 11: return "MultiCurve";
        case 12: return "MultiSurface";
        case 13: return "Curve";
        case 14: return "Surface";
        case 15: return "PolyhedralSurface";
        case 16: return "TIN";
        case 17: return "Triangle";
        default: return "unknown";
    }
}

int hexDigit(char c)
{
    if (c >= '0' && c <= '9')
        return c - '0';
    if (c >= 'a' && c <= 'f')
        return c - 'a' + 10;
    if (c >= 'A' && c <= 'F')
        return c - 'A' + 10;
    return -1;
}

/// Where a reader takes the bytes from: the data itself, or its hexadecimal digits.

class BinaryInput
{
public:
    explicit BinaryInput(std::string_view data) : pos(data.data()), end(data.data() + data.size()) {}

    [[nodiscard]] size_t remaining() const { return static_cast<size_t>(end - pos); }

    /// The callers check `remaining` first.
    void read(void * to, size_t size)
    {
        memcpy(to, pos, size);
        pos += size;
    }

    void skip(size_t size) { pos += size; }

    static constexpr bool is_raw = true;

private:
    const char * pos;
    const char * end;
};

class HexInput
{
public:
    /// Every character of `text` is a hexadecimal digit and their number is even: `readGeometryHexWKB` checks it.
    explicit HexInput(std::string_view text) : pos(text.data()), end(text.data() + text.size()) {}

    [[nodiscard]] size_t remaining() const { return static_cast<size_t>(end - pos) / 2; }

    void read(void * to, size_t size)
    {
        UInt8 * bytes = static_cast<UInt8 *>(to);
        for (size_t i = 0; i < size; ++i)
            bytes[i] = static_cast<UInt8>(hexDigit(pos[2 * i]) * 16 + hexDigit(pos[2 * i + 1]));
        pos += 2 * size;
    }

    void skip(size_t size) { pos += 2 * size; }

    static constexpr bool is_raw = false;

private:
    const char * pos;
    const char * end;
};

template <typename Input>
class WKBReader
{
public:
    WKBReader(Input input_, GeometryOrCollection & result_) : input(input_), result(result_) {}

    void read(Int32 * srid)
    {
        const Header header = readHeader();
        if (srid)
            *srid = header.srid;

        if (header.type == WKB_GEOMETRYCOLLECTION)
        {
            result.startCollection();
            readCollection(header, 1);
        }
        else
        {
            geometry = &result.startGeometry();
            readBody(header);
        }
    }

private:
    struct Header
    {
        bool little_endian = true;
        UInt32 type = 0;
        bool has_z = false;
        bool has_m = false;
        Int32 srid = 0;

        [[nodiscard]] size_t pointSize() const { return sizeof(Float64) * (2 + static_cast<size_t>(has_z) + static_cast<size_t>(has_m)); }
    };

    Input input;
    GeometryOrCollection & result;
    /// The geometry that is read now: the result, or a member of the collection.
    Geometry * geometry = nullptr;

    /// The members of a collection, after its header: a count and the geometries, each with a header of its own.
    /// The members of a collection inside it are added in its place. A member has the same coordinates (Z, M)
    /// as the collection, as a member of a multi-geometry has; its spatial reference identifier is ignored.
    void readCollection(const Header & header, size_t depth)
    {
        if (depth > MAX_GEOMETRY_COLLECTION_NESTING_DEPTH)
            throw Exception(
                ErrorCodes::TOO_DEEP_RECURSION,
                "Cannot read a geometry from WKB: geometry collections are nested deeper than {} levels",
                MAX_GEOMETRY_COLLECTION_NESTING_DEPTH);

        const UInt32 count = readMemberCount(header);
        for (UInt32 i = 0; i < count; ++i)
        {
            const Header member = readHeader();
            if (member.has_z != header.has_z || member.has_m != header.has_m)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Cannot read a geometry from WKB: a member of a {} has other coordinates (Z, M) than the {} itself",
                    typeName(header.type), typeName(header.type));

            if (member.type == WKB_GEOMETRYCOLLECTION)
            {
                readCollection(member, depth + 1);
            }
            else
            {
                geometry = &result.addMember(GeometryType::Point);
                readBody(member);
            }
        }
    }

    /// What follows the header of a geometry that is not a collection.
    void readBody(const Header & header)
    {
        switch (header.type)
        {
            case WKB_POINT:
            {
                geometry->clear(GeometryType::Point);
                Point point;
                if (readPoint(header, point))
                    geometry->add(point);
                break;
            }
            case WKB_LINESTRING:
                geometry->clear(GeometryType::LineString);
                readPoints(header);
                break;
            case WKB_POLYGON:
                geometry->clear(GeometryType::Polygon);
                readRings(header);
                break;
            case WKB_MULTIPOINT:
            {
                geometry->clear(GeometryType::MultiPoint);
                const UInt32 count = readMemberCount(header);
                for (UInt32 i = 0; i < count; ++i)
                {
                    const Header member = readMemberHeader(header, WKB_POINT);
                    Point point;
                    /// A multi-point has no place for an empty point: it is skipped.
                    if (readPoint(member, point))
                        geometry->add(point);
                }
                break;
            }
            case WKB_MULTILINESTRING:
            {
                geometry->clear(GeometryType::MultiLineString);
                const UInt32 count = readMemberCount(header);
                for (UInt32 i = 0; i < count; ++i)
                {
                    readPoints(readMemberHeader(header, WKB_LINESTRING));
                    geometry->endPart();
                }
                break;
            }
            case WKB_MULTIPOLYGON:
            {
                geometry->clear(GeometryType::MultiPolygon);
                const UInt32 count = readMemberCount(header);
                for (UInt32 i = 0; i < count; ++i)
                {
                    readRings(readMemberHeader(header, WKB_POLYGON));
                    geometry->endPolygon();
                }
                break;
            }
            default:
                /// `readHeader` lets only these types and a collection through, and a collection is read by its caller.
                break;
        }
    }

    [[nodiscard]] size_t remaining() const { return input.remaining(); }

    void checkRemaining(size_t size) const
    {
        if (remaining() < size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot read a geometry from WKB: the data is truncated");
    }

    UInt32 readUInt32(bool little_endian)
    {
        /// Every loop of the reader over the members, the rings and the lines reads the type or the count of one
        /// for a step, and it can have no points. So the steps are counted here.
        checkInterrupt();

        checkRemaining(4);
        UInt8 bytes[4];
        input.read(bytes, 4);
        if (little_endian)
            return static_cast<UInt32>(bytes[0]) | (static_cast<UInt32>(bytes[1]) << 8) | (static_cast<UInt32>(bytes[2]) << 16)
                | (static_cast<UInt32>(bytes[3]) << 24);
        return static_cast<UInt32>(bytes[3]) | (static_cast<UInt32>(bytes[2]) << 8) | (static_cast<UInt32>(bytes[1]) << 16)
            | (static_cast<UInt32>(bytes[0]) << 24);
    }

    /// The size is checked by the caller.
    Float64 readFloat64(bool little_endian)
    {
        UInt64 bits = 0;
        input.read(&bits, sizeof(bits));
        if (little_endian != (std::endian::native == std::endian::little))
            bits = std::byteswap(bits);
        return std::bit_cast<Float64>(bits);
    }

    Header readHeader()
    {
        Header header;

        checkRemaining(1);
        UInt8 byte_order = 0;
        input.read(&byte_order, 1);
        if (byte_order > 1)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot read a geometry from WKB: the byte order mark is {}, not 0 or 1", static_cast<UInt32>(byte_order));
        header.little_endian = byte_order == 1;

        const UInt32 code = readUInt32(header.little_endian);
        header.has_z = (code & EWKB_Z) != 0;
        header.has_m = (code & EWKB_M) != 0;

        /// The codes of the standard: 1001 is a point with Z, 2001 with M, 3001 with both.
        UInt32 type = code & ~(EWKB_Z | EWKB_M | EWKB_SRID | EWKB_IGNORED);
        if (type >= 1000 && type < 4000)
        {
            const UInt32 dimensions = type / 1000;
            header.has_z = header.has_z || dimensions == 1 || dimensions == 3;
            header.has_m = header.has_m || dimensions == 2 || dimensions == 3;
            type %= 1000;
        }

        if (type >= WKB_FIRST_UNSUPPORTED && type <= WKB_LAST_UNSUPPORTED)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Geometries of the type {} are not supported", typeName(type));
        if (type < WKB_POINT || type > WKB_GEOMETRYCOLLECTION)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot read a geometry from WKB: unknown type code {}", code);
        header.type = type;

        if (code & EWKB_SRID)
            header.srid = normalizeSRID(static_cast<Int32>(readUInt32(header.little_endian)));

        return header;
    }

    /// The header of a member of a multi-geometry. Its byte order can differ, and its spatial reference identifier
    /// is ignored, but it has the same coordinates as the multi-geometry, as PostGIS requires.
    Header readMemberHeader(const Header & parent, UInt32 type)
    {
        const Header member = readHeader();
        if (member.type != type)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot read a geometry from WKB: a {} contains a {}", typeName(parent.type), typeName(member.type));
        if (member.has_z != parent.has_z || member.has_m != parent.has_m)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot read a geometry from WKB: a member of a {} has other coordinates (Z, M) than the {} itself",
                typeName(parent.type), typeName(parent.type));
        return member;
    }

    /// The number of members of a multi-geometry. Every member takes at least nine bytes (the byte order, the type
    /// and a count; a point takes more), so a number that the rest of the data cannot hold is rejected at once.
    UInt32 readMemberCount(const Header & header)
    {
        const UInt32 count = readUInt32(header.little_endian);
        if (count > remaining() / 9)
            throw Exception(
                ErrorCodes::INCORRECT_DATA, "Cannot read a geometry from WKB: {} members do not fit in {} bytes", count, remaining());
        return count;
    }

    /// Returns false for an empty point: both `x` and `y` are NaN.
    bool readPoint(const Header & header, Point & point)
    {
        const size_t size = header.pointSize();
        checkRemaining(size);
        point.x = readFloat64(header.little_endian);
        point.y = readFloat64(header.little_endian);
        input.skip(size - 2 * sizeof(Float64));
        return !(std::isnan(point.x) && std::isnan(point.y));
    }

    /// A count and the points of a line or of a ring. Returns the count.
    UInt32 readPoints(const Header & header)
    {
        const UInt32 count = readUInt32(header.little_endian);
        const size_t size = header.pointSize();
        if (count > remaining() / size)
            throw Exception(
                ErrorCodes::INCORRECT_DATA, "Cannot read a geometry from WKB: {} points do not fit in {} bytes", count, remaining());

        const size_t old_size = geometry->points.size();
        resizeWithInterrupt(geometry->points, old_size + count);
        Point * out = geometry->points.data() + old_size;

        if (Input::is_raw && size == sizeof(Point) && header.little_endian && std::endian::native == std::endian::little)
        {
            /// The points are stored the way they are written: they are copied in blocks, with a look at the query
            /// between them, because a line can have tens of millions of them.
            for (size_t begin = 0; begin < count; begin += interrupt_period)
            {
                const size_t block = std::min<size_t>(count - begin, interrupt_period);
                input.read(out + begin, block * sizeof(Point));
                checkInterruptAfterPass(block);
            }
        }
        else
        {
            const size_t skip = size - 2 * sizeof(Float64);
            for (UInt32 i = 0; i < count; ++i)
            {
                checkInterruptAtStep(i);
                out[i].x = readFloat64(header.little_endian);
                out[i].y = readFloat64(header.little_endian);
                input.skip(skip);
            }
        }
        return count;
    }

    /// The rings of a polygon. A ring without points is skipped, as PostGIS does.
    void readRings(const Header & header)
    {
        const UInt32 count = readUInt32(header.little_endian);
        /// Every ring takes at least the four bytes of its count.
        if (count > remaining() / 4)
            throw Exception(
                ErrorCodes::INCORRECT_DATA, "Cannot read a geometry from WKB: {} rings do not fit in {} bytes", count, remaining());

        for (UInt32 i = 0; i < count; ++i)
            if (readPoints(header) != 0)
                geometry->endPart();
    }
};


class WKBWriter
{
public:
    WKBWriter(String & out_, bool little_endian_, bool is_extended_, Int32 srid_)
        : out(out_), little_endian(little_endian_), is_extended(is_extended_), srid(is_extended_ && srid_ > 0 ? srid_ : 0)
    {
    }

    void write(const GeometryView & geometry)
    {
        const auto & parts = geometry.parts;

        /// The bytes of a geometry of many points are gigabytes: with the memory for all of them at once
        /// the string does not copy itself while it grows.
        out.reserve(out.size() + sizeLimit(geometry));

        /// WKB of the standard has no empty members: a geometry without points is written without them.
        const bool write_members = is_extended || !isEmpty(geometry);

        switch (geometry.type)
        {
            case GeometryType::Point:
                appendHeader(WKB_POINT, srid);
                if (parts.empty() || parts[0].size == 0)
                    appendEmptyPoint();
                else
                    appendPoints(PointsView(parts[0].data, 1));
                break;

            case GeometryType::LineString:
                appendHeader(WKB_LINESTRING, srid);
                appendLine(parts.empty() ? PointsView() : parts[0].points());
                break;

            case GeometryType::Ring:
            case GeometryType::Box:
            case GeometryType::Polygon:
                appendHeader(WKB_POLYGON, srid);
                appendRings(geometry, 0, parts.size());
                break;

            case GeometryType::MultiPoint:
            {
                appendHeader(WKB_MULTIPOINT, srid);
                size_t count = 0;
                for (const Part & part : parts)
                    count += part.size;
                appendCount(count);
                for (const Part & part : parts)
                {
                    for (size_t i = 0; i < part.size; ++i)
                    {
                        appendHeader(WKB_POINT, 0);
                        appendPoints(PointsView(part.data + i, 1));
                    }
                }
                break;
            }

            case GeometryType::MultiLineString:
                appendHeader(WKB_MULTILINESTRING, srid);
                if (!write_members)
                {
                    appendCount(0);
                    break;
                }
                appendCount(parts.size());
                for (const Part & part : parts)
                {
                    appendHeader(WKB_LINESTRING, 0);
                    appendLine(part.points());
                }
                break;

            case GeometryType::MultiPolygon:
            {
                appendHeader(WKB_MULTIPOLYGON, srid);
                if (!write_members)
                {
                    appendCount(0);
                    break;
                }
                size_t count = 0;
                for (size_t i = 0; i < parts.size(); ++i)
                    count += i == 0 || parts[i].starts_polygon;
                appendCount(count);
                for (size_t begin = 0; begin < parts.size();)
                {
                    size_t polygon_end = begin + 1;
                    while (polygon_end < parts.size() && !parts[polygon_end].starts_polygon)
                        ++polygon_end;
                    appendHeader(WKB_POLYGON, 0);
                    appendRings(geometry, begin, polygon_end);
                    begin = polygon_end;
                }
                break;
            }
        }
    }

    /// A collection: its header, the number of the members, and every member as a geometry of its own without
    /// a spatial reference identifier. A geometry that is not a collection as it is.
    void writeCollection(const CollectionView & collection)
    {
        if (!collection.is_collection)
        {
            write(collection.members.front());
            return;
        }

        out.reserve(out.size() + sizeLimit(collection));
        appendHeader(WKB_GEOMETRYCOLLECTION, srid);
        appendCount(collection.members.size());
        const Int32 srid_of_collection = srid;
        srid = 0;
        for (const GeometryView & member : collection.members)
        {
            checkInterrupt();
            write(member);
        }
        srid = srid_of_collection;
    }

    static size_t sizeLimit(const CollectionView & collection)
    {
        size_t res = 32;
        for (const GeometryView & member : collection.members)
            res += sizeLimit(member);
        return res;
    }

    /// The bytes of the geometry are not more than this: a header and a count for the geometry and for every part,
    /// the coordinates of every point, and a header for every point of a multi-point.
    static size_t sizeLimit(const GeometryView & geometry)
    {
        size_t points = 0;
        for (const Part & part : geometry.parts)
            points += part.size;
        const size_t point_size = geometry.type == GeometryType::MultiPoint ? 21 : 16;
        return 32 + geometry.parts.size() * 13 + points * point_size;
    }

private:
    String & out;
    bool little_endian;
    bool is_extended;
    Int32 srid;

    void appendUInt32(UInt32 value)
    {
        char bytes[4];
        for (size_t i = 0; i < 4; ++i)
            bytes[i] = static_cast<char>(static_cast<UInt8>(value >> (little_endian ? 8 * i : 24 - 8 * i)));
        out.append(bytes, 4);
    }

    void appendUInt64(UInt64 value)
    {
        char bytes[8];
        for (size_t i = 0; i < 8; ++i)
            bytes[i] = static_cast<char>(static_cast<UInt8>(value >> (little_endian ? 8 * i : 56 - 8 * i)));
        out.append(bytes, 8);
    }

    void appendCount(size_t count)
    {
        /// The counts of the format are 32-bit.
        if (count > 0xFFFFFFFFULL)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A geometry with {} elements is too large for WKB", count);
        appendUInt32(static_cast<UInt32>(count));
    }

    /// Only the geometry itself has the spatial reference identifier, not its members.
    void appendHeader(UInt32 type, Int32 header_srid)
    {
        /// A header is a member: a point of a multi-point, a line, a polygon.
        checkInterrupt();
        out += little_endian ? '\x01' : '\x00';
        if (header_srid > 0)
        {
            appendUInt32(type | EWKB_SRID);
            appendUInt32(static_cast<UInt32>(header_srid));
        }
        else
            appendUInt32(type);
    }

    void appendEmptyPoint()
    {
        appendUInt64(EMPTY_POINT_COORDINATE);
        appendUInt64(EMPTY_POINT_COORDINATE);
    }

    void appendPoints(PointsView points)
    {
        if (points.empty())
            return;

        if (little_endian && std::endian::native == std::endian::little)
        {
            /// The points are stored the way they are written. The bytes of a line of tens of millions of points
            /// are added in blocks, with a look at the query between them.
            const char * const bytes = reinterpret_cast<const char *>(points.data());
            const size_t size = points.size() * sizeof(Point);
            static constexpr size_t large_size = 1 << 16;
            if (size < large_size) [[likely]]
            {
                out.append(bytes, size);
                checkInterruptAfterPass(points.size());
            }
            else
                appendWithInterrupt(out, bytes, bytes + size);
            return;
        }

        for (const Point & point : points)
        {
            checkInterrupt();
            appendUInt64(std::bit_cast<UInt64>(point.x));
            appendUInt64(std::bit_cast<UInt64>(point.y));
        }
    }

    void appendLine(PointsView points)
    {
        appendCount(points.size());
        appendPoints(points);
    }

    /// The rings of one polygon: the parts `[begin, end)`. A ring without points is not written.
    void appendRings(const GeometryView & geometry, size_t begin, size_t end)
    {
        size_t count = 0;
        for (size_t i = begin; i < end; ++i)
            count += geometry.parts[i].size != 0;
        appendCount(count);
        for (size_t i = begin; i < end; ++i)
            if (geometry.parts[i].size != 0)
                appendLine(geometry.parts[i].points());
    }
};

static_assert(sizeof(Point) == 2 * sizeof(Float64), "The points of WKB are read and written as they are stored");

/// As PostGIS reads the byte order argument of `ST_AsBinary`: `XDR` in front, in any letter case, is the big-endian
/// one and anything else is the little-endian one.
bool isLittleEndian(std::string_view byte_order)
{
    return !(byte_order.size() >= 3 && (byte_order[0] == 'X' || byte_order[0] == 'x') && (byte_order[1] == 'D' || byte_order[1] == 'd')
        && (byte_order[2] == 'R' || byte_order[2] == 'r'));
}

}

namespace
{

/// The result of a reader of collections for a caller that takes one geometry.
void takeGeometry(GeometryOrCollection & result, Geometry & geometry)
{
    if (result.is_collection)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Geometries of the type GeometryCollection are not supported");
    std::swap(result.geometry, geometry);
}

}

void readGeometryWKB(std::string_view data, GeometryOrCollection & result, Int32 * srid)
{
    result.startGeometry().clear(GeometryType::Point);
    WKBReader<BinaryInput>(BinaryInput(data), result).read(srid);
}

void readGeometryWKB(std::string_view data, Geometry & geometry, Int32 * srid)
{
    GeometryOrCollection result;
    std::swap(result.geometry, geometry);
    readGeometryWKB(data, result, srid);
    takeGeometry(result, geometry);
}

void readGeometryHexWKB(std::string_view text, Geometry & geometry, Int32 * srid)
{
    GeometryOrCollection result;
    std::swap(result.geometry, geometry);
    readGeometryHexWKB(text, result, srid);
    takeGeometry(result, geometry);
}

void readGeometryHexWKB(std::string_view text, GeometryOrCollection & result, Int32 * srid)
{
    if (text.size() % 2 != 0)
        throw Exception(
            ErrorCodes::INCORRECT_DATA, "Cannot read a geometry from hexadecimal WKB: the number of digits ({}) is odd", text.size());

    /// All digits are checked, also the ones after the geometry, as PostGIS does. The bytes are then decoded while
    /// they are read, without a buffer. The text can be gigabytes, so it is checked in blocks, with a look at the query
    /// between them.
    const size_t invalid = findIndexWithInterrupt(0, text.size(), [&](size_t i) { return hexDigit(text[i]) < 0; });
    if (invalid != text.size())
        throw Exception(
            ErrorCodes::INCORRECT_DATA, "Cannot read a geometry from hexadecimal WKB: not a hexadecimal digit at position {}", invalid);

    result.startGeometry().clear(GeometryType::Point);
    WKBReader<HexInput>(HexInput(text), result).read(srid);
}

void writeGeometryWKB(const GeometryView & geometry, String & out, bool little_endian)
{
    out.clear();
    WKBWriter(out, little_endian, false, 0).write(geometry);
}

void writeGeometryEWKB(const GeometryView & geometry, String & out, bool little_endian, Int32 srid)
{
    out.clear();
    WKBWriter(out, little_endian, true, srid).write(geometry);
}

void writeCollectionWKB(const CollectionView & collection, String & out, bool little_endian)
{
    out.clear();
    WKBWriter(out, little_endian, false, 0).writeCollection(collection);
}

void writeCollectionEWKB(const CollectionView & collection, String & out, bool little_endian, Int32 srid)
{
    out.clear();
    WKBWriter(out, little_endian, true, srid).writeCollection(collection);
}

namespace
{

/// Replaces the bytes of the string by their hexadecimal digits.
void bytesToDigits(String & out)
{
    /// The bytes are replaced by their digits in place, from the end, so that no byte is overwritten before it is read:
    /// block by block, with a look at the query between the blocks. The new half of the string is not filled first.
    static constexpr char digits[] = "0123456789ABCDEF";
    static constexpr size_t block_size = 1 << 16;
    const size_t size = out.size();
    out.resize_and_overwrite(size * 2, [](char *, size_t new_size) { return new_size; });
    /// Through a pointer: a character that is written by the index of the string can be a part of the string
    /// itself for the compiler, which then reads where the characters are before every one of them.
    char * const data = out.data();
    size_t i = size;
    while (i > 0)
    {
        const size_t block_begin = i > block_size ? i - block_size : 0;
        const size_t block_bytes = i - block_begin;
        for (; i > block_begin; --i)
        {
            const UInt8 byte = static_cast<UInt8>(data[i - 1]);
            data[2 * i - 2] = digits[byte >> 4];
            data[2 * i - 1] = digits[byte & 15];
        }
        checkInterruptAfterPass(block_bytes);
    }
}

}

void writeGeometryHexEWKB(const GeometryView & geometry, String & out, bool little_endian, Int32 srid)
{
    /// The digits are twice the bytes. With the memory for them from the start, the string is not copied when
    /// the bytes become digits, and a geometry of many points is gigabytes of them.
    out.clear();
    out.reserve(2 * WKBWriter::sizeLimit(geometry));
    WKBWriter(out, little_endian, true, srid).write(geometry);
    bytesToDigits(out);
}

void writeCollectionHexEWKB(const CollectionView & collection, String & out, bool little_endian, Int32 srid)
{
    out.clear();
    out.reserve(2 * WKBWriter::sizeLimit(collection));
    WKBWriter(out, little_endian, true, srid).writeCollection(collection);
    bytesToDigits(out);
}

void asBinary(const CollectionView & geometry, String & out)
{
    writeCollectionWKB(geometry, out);
}

void asBinaryWithByteOrder(const CollectionView & geometry, std::string_view byte_order, String & out)
{
    writeCollectionWKB(geometry, out, isLittleEndian(byte_order));
}

void asEWKB(const CollectionView & geometry, Int32 srid, String & out)
{
    writeCollectionEWKB(geometry, out, true, srid);
}

void asEWKBWithByteOrder(const CollectionView & geometry, Int32 srid, std::string_view byte_order, String & out)
{
    writeCollectionEWKB(geometry, out, isLittleEndian(byte_order), srid);
}

void asHexEWKB(const CollectionView & geometry, Int32 srid, String & out)
{
    writeCollectionHexEWKB(geometry, out, true, srid);
}

void asHexEWKBWithByteOrder(const CollectionView & geometry, Int32 srid, std::string_view byte_order, String & out)
{
    writeCollectionHexEWKB(geometry, out, isLittleEndian(byte_order), srid);
}

void geomFromWKB(std::string_view data, GeometryOrCollection & result)
{
    readGeometryWKB(data, result);
}

void geomFromHexWKB(std::string_view text, GeometryOrCollection & result)
{
    readGeometryHexWKB(text, result);
}

}

}
