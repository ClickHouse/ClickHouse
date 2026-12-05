#include <Common/Geometry/Formats.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>

#include <algorithm>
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

constexpr char GEOHASH_ALPHABET[] = "0123456789bcdefghjkmnpqrstuvwxyz";

/// The length of the hash of a point when it is not given, which is also the largest length of the hash
/// of another geometry when it is not given, as in PostGIS.
constexpr size_t GEOHASH_DEFAULT_MAX_LENGTH = 20;
constexpr size_t GEOHASH_BITS_PER_CHARACTER = 5;

/// The value of a character of a hash, or -1.
int geoHashValue(char c)
{
    if (c >= 'A' && c <= 'Z')
        c = static_cast<char>(c - 'A' + 'a');
    if (c >= '0' && c <= '9')
        return c - '0';
    /// The letters without `a`, `i`, `l` and `o`.
    switch (c)
    {
        case 'b': return 10;
        case 'c': return 11;
        case 'd': return 12;
        case 'e': return 13;
        case 'f': return 14;
        case 'g': return 15;
        case 'h': return 16;
        case 'j': return 17;
        case 'k': return 18;
        case 'm': return 19;
        case 'n': return 20;
        case 'p': return 21;
        case 'q': return 22;
        case 'r': return 23;
        case 's': return 24;
        case 't': return 25;
        case 'u': return 26;
        case 'v': return 27;
        case 'w': return 28;
        case 'x': return 29;
        case 'y': return 30;
        case 'z': return 31;
        default: return -1;
    }
}

/// The middle of a bounding box or of a cell along one axis: the last characters of a long hash depend on its
/// last bit. PostGIS calculates `min + (max - min) / 2`, and in its build for AArch64 the halving and the addition
/// are one fused operation with one rounding. The fused operation is used here on every platform, so that
/// the results do not depend on the platform; they differ from the two separate operations only when the halving
/// underflows, that is for an interval about as short as the smallest positive number.
Float64 middleOfInterval(Float64 min, Float64 max)
{
    return std::fma(max - min, 0.5, min);
}

/// The bits of a hash are the halves that the longitude and the latitude fall in, in turn, starting from the longitude.
/// A value on the middle is in the upper half.
void appendGeoHash(Float64 longitude, Float64 latitude, size_t length, String & out)
{
    Float64 longitude_min = -180;
    Float64 longitude_max = 180;
    Float64 latitude_min = -90;
    Float64 latitude_max = 90;

    bool is_longitude = true;
    for (size_t i = 0; i < length; ++i)
    {
        UInt32 value = 0;
        for (size_t bit = 0; bit < GEOHASH_BITS_PER_CHARACTER; ++bit)
        {
            Float64 & min = is_longitude ? longitude_min : latitude_min;
            Float64 & max = is_longitude ? longitude_max : latitude_max;
            const Float64 coordinate = is_longitude ? longitude : latitude;
            const Float64 middle = (min + max) / 2;
            value <<= 1;
            if (coordinate >= middle)
            {
                value |= 1;
                min = middle;
            }
            else
                max = middle;
            is_longitude = !is_longitude;
        }
        out += GEOHASH_ALPHABET[value];
    }
}

/// How many characters the hash of a bounding box has: as many as the box stays inside of one cell, that is in one half
/// of the longitudes, then in one half of the latitudes of it, and so on. A box that touches the middle is in the half
/// it touches from; a box that is a point on the middle is in the upper one.
/// A point never leaves its cell, and a very small box leaves it late: the length is limited, as in PostGIS.
size_t geoHashLength(const Box & box)
{
    Float64 longitude_min = -180;
    Float64 longitude_max = 180;
    Float64 latitude_min = -90;
    Float64 latitude_max = 90;

    constexpr size_t max_bits = GEOHASH_DEFAULT_MAX_LENGTH * GEOHASH_BITS_PER_CHARACTER;

    size_t bits = 0;
    bool is_longitude = true;
    for (; bits < max_bits; ++bits)
    {
        Float64 & min = is_longitude ? longitude_min : latitude_min;
        Float64 & max = is_longitude ? longitude_max : latitude_max;
        const Float64 box_min = is_longitude ? box.min_corner.x : box.min_corner.y;
        const Float64 box_max = is_longitude ? box.max_corner.x : box.max_corner.y;
        const Float64 middle = (min + max) / 2;
        if (box_min >= middle)
            min = middle;
        else if (box_max <= middle)
            max = middle;
        else
            break;
        is_longitude = !is_longitude;
    }
    return bits / GEOHASH_BITS_PER_CHARACTER;
}

}

bool geoHash(const GeometryView & geometry, Int64 max_chars, String & out)
{
    out.clear();

    if (max_chars > MAX_GEOHASH_LENGTH)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The length of a GeoHash is {}, it must be at most {}", max_chars, MAX_GEOHASH_LENGTH);

    Box box;
    bool has_points = false;
    for (const Part & part : geometry.parts)
    {
        /// A geometry can have millions of parts and a part can have millions of points.
        checkInterrupt();
        for (size_t i = 0; i < part.size; ++i)
        {
            checkInterruptAtStep(i);
            const Point & point = part.data[i];

            /// Every point is checked, and not the bounding box, so that a NaN does not pass wherever it is:
            /// the minimum and the maximum skip it. (PostGIS gives a hash that depends on the place of the NaN.)
            if (!(point.x >= -180 && point.x <= 180 && point.y >= -90 && point.y <= 90))
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "A GeoHash requires coordinates in degrees: longitudes in [-180, 180] and latitudes in [-90, 90], "
                    "but the geometry has the point ({} {})",
                    point.x, point.y);

            if (!has_points)
            {
                box = Box(point, point);
                has_points = true;
                continue;
            }
            box.min_corner.x = std::min(box.min_corner.x, point.x);
            box.min_corner.y = std::min(box.min_corner.y, point.y);
            box.max_corner.x = std::max(box.max_corner.x, point.x);
            box.max_corner.y = std::max(box.max_corner.y, point.y);
        }
        /// The points of a part that is shorter than the period of the looks.
        checkInterruptAfterPass(part.size);
    }

    if (!has_points)
        return false;

    const size_t length = max_chars > 0 ? static_cast<size_t>(max_chars) : geoHashLength(box);

    const Float64 longitude = middleOfInterval(box.min_corner.x, box.max_corner.x);
    const Float64 latitude = middleOfInterval(box.min_corner.y, box.max_corner.y);
    appendGeoHash(longitude, latitude, length, out);
    return true;
}

Box boxFromGeoHash(std::string_view hash, Int64 precision)
{
    size_t length = hash.size();
    if (precision >= 0 && static_cast<UInt64>(precision) < length)
        length = static_cast<size_t>(precision);

    Box box(Point(-180, -90), Point(180, 90));
    bool is_longitude = true;
    for (size_t i = 0; i < length; ++i)
    {
        /// A hash is as long as its string, and every character of it is checked and halves the box five times.
        checkInterruptAtStep(i);

        const int value = geoHashValue(hash[i]);
        if (value < 0)
        {
            const UInt8 code = static_cast<UInt8>(hash[i]);
            if (code >= 0x20 && code < 0x7F)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The character '{}' at position {} is not a character of a GeoHash", hash[i], i);
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "The byte {} at position {} is not a character of a GeoHash", static_cast<UInt32>(code), i);
        }

        /// From the highest bit of the character.
        for (size_t bit = GEOHASH_BITS_PER_CHARACTER; bit > 0; --bit)
        {
            Float64 & min = is_longitude ? box.min_corner.x : box.min_corner.y;
            Float64 & max = is_longitude ? box.max_corner.x : box.max_corner.y;
            const Float64 middle = (min + max) / 2;
            if ((value >> (bit - 1)) & 1)
                min = middle;
            else
                max = middle;
            is_longitude = !is_longitude;
        }
    }
    return box;
}

namespace
{

void boxToPolygon(const Box & box, Geometry & result)
{
    result.clear(GeometryType::Polygon);
    result.add(box.min_corner.x, box.min_corner.y);
    result.add(box.min_corner.x, box.max_corner.y);
    result.add(box.max_corner.x, box.max_corner.y);
    result.add(box.max_corner.x, box.min_corner.y);
    result.add(box.min_corner.x, box.min_corner.y);
    result.endPart();
}

}

void geomFromGeoHash(std::string_view hash, Int64 precision, Geometry & result)
{
    const Box box = boxFromGeoHash(hash, precision);

    /// The cell of a long hash has no width or no height: the middle of two adjacent numbers is one of them.
    /// PostGIS returns a point or a line of two points then.
    if (box.min_corner == box.max_corner)
    {
        result.clear(GeometryType::Point);
        result.add(box.min_corner.x, box.min_corner.y);
        return;
    }
    if (box.min_corner.x == box.max_corner.x || box.min_corner.y == box.max_corner.y)
    {
        result.clear(GeometryType::LineString);
        result.add(box.min_corner.x, box.min_corner.y);
        result.add(box.max_corner.x, box.max_corner.y);
        return;
    }

    boxToPolygon(box, result);
}

void pointFromGeoHash(std::string_view hash, Int64 precision, Point & result)
{
    const Box box = boxFromGeoHash(hash, precision);
    result.x = middleOfInterval(box.min_corner.x, box.max_corner.x);
    result.y = middleOfInterval(box.min_corner.y, box.max_corner.y);
}

bool geoHashFull(const GeometryView & geometry, String & out)
{
    return geoHash(geometry, 0, out);
}

bool geoHashWithLength(const GeometryView & geometry, Int64 max_chars, String & out)
{
    return geoHash(geometry, max_chars, out);
}

void geomFromGeoHashFull(std::string_view hash, Geometry & result)
{
    geomFromGeoHash(hash, -1, result);
}

void geomFromGeoHashWithPrecision(std::string_view hash, Int64 precision, Geometry & result)
{
    geomFromGeoHash(hash, precision, result);
}

void box2dFromGeoHashFull(std::string_view hash, Geometry & result)
{
    boxToPolygon(boxFromGeoHash(hash, -1), result);
}

void box2dFromGeoHashWithPrecision(std::string_view hash, Int64 precision, Geometry & result)
{
    boxToPolygon(boxFromGeoHash(hash, precision), result);
}

void pointFromGeoHashFull(std::string_view hash, Point & result)
{
    pointFromGeoHash(hash, -1, result);
}

void pointFromGeoHashWithPrecision(std::string_view hash, Int64 precision, Point & result)
{
    pointFromGeoHash(hash, precision, result);
}

}

}
