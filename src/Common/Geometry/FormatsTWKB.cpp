#include <Common/Geometry/Formats.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <span>

/// TWKB, "tiny WKB" (https://github.com/TWKB/Specification): the coordinates are multiplied by a power of ten, rounded
/// to integers and written as the differences from the previous point, in as many bytes as a number needs.
///
/// A geometry is: a byte with the type (the low four bits) and the precision (the high ones), a byte of flags,
/// then, if the flags tell so, a byte of the extended dimensions, the size of the rest, the bounding box,
/// and after them the counts and the points. A collection of geometries of different types has the count
/// of its members there, their identifiers if the flags tell so, and the members: each of them is a geometry
/// of its own, with all of the above.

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

constexpr UInt8 TWKB_POINT = 1;
constexpr UInt8 TWKB_LINESTRING = 2;
constexpr UInt8 TWKB_POLYGON = 3;
constexpr UInt8 TWKB_MULTIPOINT = 4;
constexpr UInt8 TWKB_MULTILINESTRING = 5;
constexpr UInt8 TWKB_MULTIPOLYGON = 6;
constexpr UInt8 TWKB_COLLECTION = 7;

constexpr UInt8 TWKB_HAS_BOX = 0x01;
constexpr UInt8 TWKB_HAS_SIZE = 0x02;
constexpr UInt8 TWKB_HAS_IDS = 0x04;
constexpr UInt8 TWKB_HAS_EXTENDED_DIMENSIONS = 0x08;
constexpr UInt8 TWKB_IS_EMPTY = 0x10;

constexpr UInt8 TWKB_HAS_Z = 0x01;
constexpr UInt8 TWKB_HAS_M = 0x02;

constexpr Int64 TWKB_MIN_PRECISION = -7;
constexpr Int64 TWKB_MAX_PRECISION = 7;

/// The least numbers of points that a line and a ring keep when the repeated points are left out.
constexpr size_t TWKB_MIN_LINE_POINTS = 2;
constexpr size_t TWKB_MIN_RING_POINTS = 4;

/// A coordinate after the multiplication is below this limit, 2^62, so that a difference of two of them
/// is a number of 64 bits.
constexpr Float64 TWKB_COORDINATE_LIMIT = 0x1p62;

/// The powers of ten from 10^-7 to 10^7 that the writer multiplies the coordinates by. PostGIS keeps the power
/// in a number of single precision there, so the coordinates of a negative precision are multiplied by the closest
/// `Float32` to the power (0.100000001490116 for 0.1); the same is done here, or large coordinates would be written
/// differently.
constexpr Float32 TWKB_WRITER_SCALES[] = {1e-7F, 1e-6F, 1e-5F, 1e-4F, 1e-3F, 1e-2F, 1e-1F, 1, 1e1F, 1e2F, 1e3F, 1e4F, 1e5F, 1e6F, 1e7F};

/// The powers of ten from 10^-8 to 10^7 that the reader divides the numbers by: these are of double precision
/// in PostGIS too, and the four bits of a precision hold one value more than the writer takes.
constexpr Float64 TWKB_READER_SCALES[] = {1e-8, 1e-7, 1e-6, 1e-5, 1e-4, 1e-3, 1e-2, 1e-1, 1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7};

/// The sign is in the lowest bit, so that a small negative number is a small number too.
UInt64 zigZag(Int64 value)
{
    return value < 0 ? (static_cast<UInt64>(-(value + 1)) << 1) | 1 : static_cast<UInt64>(value) << 1;
}

Int64 unZigZag(UInt64 value)
{
    return (value & 1) ? -static_cast<Int64>(value >> 1) - 1 : static_cast<Int64>(value >> 1);
}

UInt8 typeCode(GeometryType type)
{
    switch (type)
    {
        case GeometryType::Point: return TWKB_POINT;
        case GeometryType::MultiPoint: return TWKB_MULTIPOINT;
        case GeometryType::LineString: return TWKB_LINESTRING;
        case GeometryType::MultiLineString: return TWKB_MULTILINESTRING;
        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon: return TWKB_POLYGON;
        case GeometryType::MultiPolygon: return TWKB_MULTIPOLYGON;
    }
    return TWKB_POINT;
}


class TWKBWriter
{
public:
    TWKBWriter(String & out_, Int64 precision_)
        : out(out_), precision(precision_), scale(static_cast<Float64>(TWKB_WRITER_SCALES[precision_ - TWKB_MIN_PRECISION]))
    {
    }

    void write(const GeometryView & geometry, bool with_sizes, bool with_boxes)
    {
        const UInt8 type = typeCode(geometry.type);
        out += static_cast<char>(type | (zigZag(precision) << 4));

        if (isEmpty(geometry))
        {
            /// An empty geometry has no bounding box.
            out += static_cast<char>(TWKB_IS_EMPTY | (with_sizes ? TWKB_HAS_SIZE : 0));
            if (with_sizes)
                out += '\0';
            return;
        }

        out += static_cast<char>((with_boxes ? TWKB_HAS_BOX : 0) | (with_sizes ? TWKB_HAS_SIZE : 0));
        const size_t header_size = out.size();

        if (with_boxes)
            appendBox(std::span<const GeometryView>(&geometry, 1));
        appendBody(geometry, type);

        if (with_sizes)
            insertSize(header_size);
    }

    /// A collection: its header, the number of the members, and every member as a geometry of its own, with
    /// the size and the bounding box if the collection has them. A geometry that is not a collection as it is.
    void writeCollection(const CollectionView & collection, bool with_sizes, bool with_boxes)
    {
        if (!collection.is_collection)
        {
            write(collection.members.front(), with_sizes, with_boxes);
            return;
        }

        out += static_cast<char>(TWKB_COLLECTION | (zigZag(precision) << 4));

        /// As in PostGIS, a collection of empty members only is written without them.
        if (collection.empty())
        {
            out += static_cast<char>(TWKB_IS_EMPTY | (with_sizes ? TWKB_HAS_SIZE : 0));
            if (with_sizes)
                out += '\0';
            return;
        }

        out += static_cast<char>((with_boxes ? TWKB_HAS_BOX : 0) | (with_sizes ? TWKB_HAS_SIZE : 0));
        const size_t header_size = out.size();

        if (with_boxes)
            appendBox(collection.members);
        appendVarint(collection.members.size());
        for (const GeometryView & member : collection.members)
        {
            /// A member can be an empty one, which is two bytes: the members are counted here.
            checkInterrupt();
            /// The first point of a member is written as it is, and not as the difference from the last point
            /// of the member before it.
            last_x = 0;
            last_y = 0;
            write(member, with_sizes, with_boxes);
        }

        if (with_sizes)
            insertSize(header_size);
    }

private:
    /// Writes the size of what is after `header_size`, in front of it: the size is known when the rest is written.
    void insertSize(size_t header_size)
    {
        char buffer[10];
        size_t size = 0;
        for (UInt64 value = out.size() - header_size; ; value >>= 7)
        {
            buffer[size] = static_cast<char>((value & 0x7F) | (value >= 0x80 ? 0x80 : 0));
            ++size;
            if (value < 0x80)
                break;
        }
        out.insert(header_size, buffer, size);
    }

    void appendVarint(UInt64 value)
    {
        while (value >= 0x80)
        {
            out += static_cast<char>((value & 0x7F) | 0x80);
            value >>= 7;
        }
        out += static_cast<char>(value);
    }

    [[nodiscard]] Int64 scaled(Float64 coordinate) const
    {
        /// `round` rounds a half away from zero, as PostGIS does. A NaN does not pass the comparison.
        const Float64 value = std::round(coordinate * scale);
        if (!(std::fabs(value) < TWKB_COORDINATE_LIMIT))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "The coordinate {} is too large for TWKB of the precision {}", coordinate, precision);
        return static_cast<Int64>(value);
    }

    /// The bounding box of the rounded coordinates: the least value and the size, for `x` and then for `y`.
    /// It is the box of one geometry, or of the members of a collection, of which one at least has points.
    void appendBox(std::span<const GeometryView> geometries)
    {
        Int64 min_x = std::numeric_limits<Int64>::max();
        Int64 min_y = std::numeric_limits<Int64>::max();
        Int64 max_x = std::numeric_limits<Int64>::min();
        Int64 max_y = std::numeric_limits<Int64>::min();
        for (const GeometryView & geometry : geometries)
        {
            /// A member of a collection can have no parts.
            checkInterrupt();
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                for (size_t i = 0; i < part.size; ++i)
                {
                    checkInterruptAtStep(i);
                    const Int64 x = scaled(part.data[i].x);
                    const Int64 y = scaled(part.data[i].y);
                    min_x = std::min(min_x, x);
                    max_x = std::max(max_x, x);
                    min_y = std::min(min_y, y);
                    max_y = std::max(max_y, y);
                }
            }
        }
        appendVarint(zigZag(min_x));
        appendVarint(zigZag(max_x - min_x));
        appendVarint(zigZag(min_y));
        appendVarint(zigZag(max_y - min_y));
    }

    /// Calls `f(x, y)` for the points of a line or of a ring that are written. As in PostGIS, a point that is equal to
    /// the previous one after the rounding is left out, unless the points after it are too few for `min_points` points.
    /// The points of a point or of a multi-point are all written: `min_points` is `npos` for them.
    template <typename F>
    void forEachWrittenPoint(const Part & part, size_t min_points, F && f) const
    {
        size_t written = 0;
        Int64 previous_x = 0;
        Int64 previous_y = 0;
        /// A part is a step, and so are the points of a long part: the points are gone through to count them and to write them.
        checkInterrupt();
        for (size_t i = 0; i < part.size; ++i)
        {
            checkInterruptAtStep(i);
            const Int64 x = scaled(part.data[i].x);
            const Int64 y = scaled(part.data[i].y);
            const size_t rest = part.size - i - 1;
            if (written != 0 && x == previous_x && y == previous_y && min_points != npos && written + rest >= min_points)
                continue;
            f(x, y);
            ++written;
            previous_x = x;
            previous_y = y;
        }
    }

    /// The points as the differences from the previous point of the geometry, with their count in front if it is asked.
    void appendPoints(const Part & part, size_t min_points, bool with_count)
    {
        if (with_count)
        {
            size_t count = 0;
            forEachWrittenPoint(part, min_points, [&](Int64, Int64) { ++count; });
            appendVarint(count);
        }

        forEachWrittenPoint(part, min_points, [&](Int64 x, Int64 y)
        {
            appendVarint(zigZag(x - last_x));
            appendVarint(zigZag(y - last_y));
            last_x = x;
            last_y = y;
        });
    }

    /// The polygon of the rings from `begin` to `end`. A ring without points is not written.
    void appendPolygon(std::span<const Part> parts, size_t begin, size_t end)
    {
        size_t rings = 0;
        for (size_t i = begin; i < end; ++i)
            rings += parts[i].size != 0;
        appendVarint(rings);
        for (size_t i = begin; i < end; ++i)
            if (parts[i].size != 0)
                appendPoints(parts[i], TWKB_MIN_RING_POINTS, true);
    }

    void appendBody(const GeometryView & geometry, UInt8 type)
    {
        const auto & parts = geometry.parts;
        switch (type)
        {
            case TWKB_POINT:
                for (const Part & part : parts)
                    if (part.size != 0)
                        appendPoints(Part{part.data, 1, false}, npos, false);
                break;

            case TWKB_MULTIPOINT:
                appendVarint(pointCount(geometry));
                for (const Part & part : parts)
                    appendPoints(part, npos, false);
                break;

            case TWKB_LINESTRING:
                appendVarint(pointCountOfLine(geometry));
                for (const Part & part : parts)
                    appendPoints(part, TWKB_MIN_LINE_POINTS, false);
                break;

            case TWKB_MULTILINESTRING:
                appendVarint(parts.size());
                for (const Part & part : parts)
                    appendPoints(part, TWKB_MIN_LINE_POINTS, true);
                break;

            case TWKB_POLYGON:
                /// All parts are the rings of one polygon, whatever their marks say.
                appendPolygon(parts, 0, parts.size());
                break;

            default:
            {
                size_t polygons = 0;
                for (size_t i = 0; i < parts.size(); ++i)
                    polygons += i == 0 || parts[i].starts_polygon;
                appendVarint(polygons);
                for (size_t begin = 0; begin < parts.size();)
                {
                    size_t end = begin + 1;
                    while (end < parts.size() && !parts[end].starts_polygon)
                        ++end;
                    appendPolygon(parts, begin, end);
                    begin = end;
                }
                break;
            }
        }
    }

    /// The count of the points of a line that are written; a line is one part.
    [[nodiscard]] size_t pointCountOfLine(const GeometryView & geometry) const
    {
        size_t count = 0;
        for (const Part & part : geometry.parts)
            forEachWrittenPoint(part, TWKB_MIN_LINE_POINTS, [&](Int64, Int64) { ++count; });
        return count;
    }

    static constexpr size_t npos = static_cast<size_t>(-1);

    String & out;
    const Int64 precision;
    const Float64 scale;
    Int64 last_x = 0;
    Int64 last_y = 0;
};


class TWKBReader
{
public:
    explicit TWKBReader(std::string_view data_) : data(data_) {}

    void read(GeometryOrCollection & result)
    {
        const Header header = readHeader();
        if (header.type == TWKB_COLLECTION)
        {
            result.startCollection();
            readCollection(header, result, 1);
        }
        else
        {
            readBody(header, result.startGeometry());
        }
    }

private:
    /// What is in front of the counts and the points of a geometry.
    struct Header
    {
        UInt8 type = 0;
        UInt8 flags = 0;
        bool has_z = false;
        bool has_m = false;
    };

    /// Reads the header of a geometry: of the data, or of a member of a collection, which is a geometry of its own
    /// with its own precision. The points of a geometry are the differences from the origin and not from
    /// the last point of the geometry before it.
    Header readHeader()
    {
        const UInt8 type_and_precision = readByte();
        Header header;
        header.flags = readByte();
        header.type = type_and_precision & 0x0F;
        scale = TWKB_READER_SCALES[unZigZag(type_and_precision >> 4) + 8];

        if (header.type < TWKB_POINT || header.type > TWKB_COLLECTION)
            throw Exception(
                ErrorCodes::INCORRECT_DATA, "Cannot read TWKB: unknown type of geometry {}", static_cast<UInt32>(header.type));

        dimensions = 2;
        if (header.flags & TWKB_HAS_EXTENDED_DIMENSIONS)
        {
            /// Z and M are read and dropped. Their precisions, in the other bits of the byte, are not needed.
            const UInt8 extended = readByte();
            header.has_z = (extended & TWKB_HAS_Z) != 0;
            header.has_m = (extended & TWKB_HAS_M) != 0;
            dimensions += header.has_z;
            dimensions += header.has_m;
        }

        /// The size is not needed: the data is read to the end of the geometry, and the bytes after it are ignored.
        if (header.flags & TWKB_HAS_SIZE)
            readVarint();

        /// The bounding box is not needed either. PostGIS reads it for an empty geometry too.
        if (header.flags & TWKB_HAS_BOX)
            for (size_t i = 0; i < 2 * dimensions; ++i)
                readVarint();

        last_x = 0;
        last_y = 0;
        return header;
    }

    /// The members of a collection, after its header: a count, the identifiers of the members if the collection
    /// has them, and the geometries, each with a header of its own. The members of a collection inside it are added
    /// in its place. As in PostGIS, a member has the same coordinates (Z, M) as the collection.
    void readCollection(const Header & header, GeometryOrCollection & result, size_t depth)
    {
        if (depth > MAX_GEOMETRY_COLLECTION_NESTING_DEPTH)
            throw Exception(
                ErrorCodes::TOO_DEEP_RECURSION,
                "Cannot read TWKB: geometry collections are nested deeper than {} levels",
                MAX_GEOMETRY_COLLECTION_NESTING_DEPTH);

        if (header.flags & TWKB_IS_EMPTY)
            return;

        /// A member is two bytes at least: the type and the flags.
        const size_t count = readCount(2);
        skipIds((header.flags & TWKB_HAS_IDS) != 0, count);
        for (size_t i = 0; i < count; ++i)
        {
            /// A member can be an empty one, which reads no number: the members are counted here.
            checkInterrupt();
            const Header member = readHeader();
            if (member.has_z != header.has_z || member.has_m != header.has_m)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Cannot read TWKB: the member of a geometry collection whose header ends at position {} has other coordinates "
                    "(Z, M) than the collection itself",
                    pos);

            if (member.type == TWKB_COLLECTION)
                readCollection(member, result, depth + 1);
            else
                readBody(member, result.addMember(GeometryType::Point));
        }
    }

    /// What follows the header of a geometry that is not a collection.
    void readBody(const Header & header, Geometry & geometry)
    {
        const UInt8 type = header.type;
        const UInt8 flags = header.flags;
        switch (type)
        {
            case TWKB_POINT: geometry.clear(GeometryType::Point); break;
            case TWKB_LINESTRING: geometry.clear(GeometryType::LineString); break;
            case TWKB_POLYGON: geometry.clear(GeometryType::Polygon); break;
            case TWKB_MULTIPOINT: geometry.clear(GeometryType::MultiPoint); break;
            case TWKB_MULTILINESTRING: geometry.clear(GeometryType::MultiLineString); break;
            /// `readHeader` lets only these types and a collection through, and a collection is read by its caller.
            default: geometry.clear(GeometryType::MultiPolygon); break;
        }

        if (flags & TWKB_IS_EMPTY)
            return;

        const bool has_ids = flags & TWKB_HAS_IDS;
        switch (type)
        {
            case TWKB_POINT:
                readPoints(geometry, 1);
                break;

            case TWKB_LINESTRING:
                readPoints(geometry, readCount(dimensions));
                break;

            case TWKB_POLYGON:
                readPolygon(geometry);
                break;

            case TWKB_MULTIPOINT:
            {
                const size_t count = readCount(dimensions);
                skipIds(has_ids, count);
                readPoints(geometry, count);
                break;
            }

            case TWKB_MULTILINESTRING:
            {
                const size_t count = readCount(1);
                skipIds(has_ids, count);
                for (size_t i = 0; i < count; ++i)
                {
                    readPoints(geometry, readCount(dimensions));
                    geometry.endPart();
                }
                break;
            }

            default:
            {
                const size_t count = readCount(1);
                skipIds(has_ids, count);
                for (size_t i = 0; i < count; ++i)
                {
                    readPolygon(geometry);
                    geometry.endPolygon();
                }
                break;
            }
        }
    }

    UInt8 readByte()
    {
        if (pos == data.size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot read TWKB: unexpected end of data at position {}", pos);
        const UInt8 res = static_cast<UInt8>(data[pos]);
        ++pos;
        return res;
    }

    /// A number of up to 64 bits, seven bits in a byte from the lowest ones; the high bit of a byte tells that
    /// another byte follows.
    UInt64 readVarint()
    {
        /// Every loop of the reader reads a number for a step: a coordinate, a count of a member that can be empty,
        /// an identifier. So the steps are counted here.
        checkInterrupt();

        UInt64 value = 0;
        for (size_t shift = 0;; shift += 7)
        {
            const UInt8 byte = readByte();
            /// The tenth byte has the last bit of the number.
            if (shift == 63 && byte > 1)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot read TWKB: the number that ends at position {} is too large", pos);
            value |= static_cast<UInt64>(byte & 0x7F) << shift;
            if (!(byte & 0x80))
                return value;
        }
    }

    /// The count of elements, each of which takes at least `min_bytes` bytes: a larger count than the data can hold
    /// is refused before anything is allocated.
    size_t readCount(size_t min_bytes)
    {
        const UInt64 count = readVarint();
        if (count > (data.size() - pos) / min_bytes)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot read TWKB: the count {} at position {} is larger than the rest of the data, {} bytes, can hold",
                count, pos, data.size() - pos);
        return static_cast<size_t>(count);
    }

    /// The identifiers of the members of a multi-geometry are not kept.
    void skipIds(bool has_ids, size_t count)
    {
        if (!has_ids)
            return;
        for (size_t i = 0; i < count; ++i)
            readVarint();
    }

    Int64 readCoordinate(Int64 & last)
    {
        const Int64 difference = unZigZag(readVarint());
        if (difference > 0 ? last > std::numeric_limits<Int64>::max() - difference : last < std::numeric_limits<Int64>::min() - difference)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot read TWKB: the coordinate that ends at position {} is too large", pos);
        last += difference;
        return last;
    }

    void readPoints(Geometry & geometry, size_t count)
    {
        const size_t size = geometry.points.size();
        geometry.points.resize(size + count);
        for (size_t i = 0; i < count; ++i)
        {
            const Int64 x = readCoordinate(last_x);
            const Int64 y = readCoordinate(last_y);
            for (size_t dimension = 2; dimension < dimensions; ++dimension)
                readVarint();
            geometry.points[size + i] = Point(static_cast<Float64>(x) / scale, static_cast<Float64>(y) / scale);
        }
    }

    void readPolygon(Geometry & geometry)
    {
        const size_t rings = readCount(1);
        for (size_t i = 0; i < rings; ++i)
        {
            const size_t count = readCount(dimensions);
            /// A ring without points cannot be held: it is skipped, as the other readers do.
            if (count == 0)
                continue;

            const size_t begin = geometry.points.size();
            readPoints(geometry, count);
            /// The point that closes a ring may be left out of TWKB: it is put back, as PostGIS does.
            if (!(geometry.points[begin] == geometry.points.back()))
                geometry.points.push_back(Point(geometry.points[begin]));
            geometry.endPart();
        }
    }

    std::string_view data;
    size_t pos = 0;
    Float64 scale = 1;
    size_t dimensions = 2;
    Int64 last_x = 0;
    Int64 last_y = 0;
};

}


void readGeometryTWKB(std::string_view data, GeometryOrCollection & result)
{
    result.startGeometry().clear(GeometryType::Point);
    TWKBReader(data).read(result);
}

void readGeometryTWKB(std::string_view data, Geometry & geometry)
{
    GeometryOrCollection result;
    std::swap(result.geometry, geometry);
    readGeometryTWKB(data, result);
    if (result.is_collection)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Geometries of the type GeometryCollection are not supported");
    std::swap(result.geometry, geometry);
}

void writeGeometryTWKB(const GeometryView & geometry, String & out, Int64 precision, bool with_sizes, bool with_boxes)
{
    writeCollectionTWKB(CollectionView{std::span<const GeometryView>(&geometry, 1), false}, out, precision, with_sizes, with_boxes);
}

void writeCollectionTWKB(const CollectionView & collection, String & out, Int64 precision, bool with_sizes, bool with_boxes)
{
    out.clear();
    if (precision < TWKB_MIN_PRECISION || precision > TWKB_MAX_PRECISION)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "The precision of TWKB is {}, it must be from {} to {}",
            precision, TWKB_MIN_PRECISION, TWKB_MAX_PRECISION);
    TWKBWriter(out, precision).writeCollection(collection, with_sizes, with_boxes);
}

void asTWKB(const CollectionView & geometry, String & out)
{
    writeCollectionTWKB(geometry, out);
}

void asTWKBWithPrecision(const CollectionView & geometry, Int64 precision, String & out)
{
    writeCollectionTWKB(geometry, out, precision);
}

void asTWKBWithOptions(
    const CollectionView & geometry,
    Int64 precision,
    Int64 /*precision_z*/,
    Int64 /*precision_m*/,
    bool with_sizes,
    bool with_boxes,
    String & out)
{
    writeCollectionTWKB(geometry, out, precision, with_sizes, with_boxes);
}

void geomFromTWKB(std::string_view data, GeometryOrCollection & result)
{
    readGeometryTWKB(data, result);
}

}

}
