#include <Common/Geometry/Formats.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>

#include <fast_float/fast_float.h>
#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <iterator>
#include <limits>
#include <span>

/// The text formats other than WKT: the encoded polyline, the path data of SVG, KML, GML,
/// and the degrees, minutes and seconds of a point.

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

/// The closest `Float64` to 10^exponent, which is the power itself up to 10^22; infinity above 10^308.
/// It is not `pow`, so that the result is the same with every library.
Float64 powerOfTen(Int64 exponent)
{
    if (exponent <= 0)
        return 1;
    if (exponent > std::numeric_limits<Float64>::max_exponent10)
        return std::numeric_limits<Float64>::infinity();

    char text[8] = "1e";
    const char * end = std::to_chars(text + 2, text + sizeof(text), exponent).ptr;
    Float64 power = 0;
    fast_float::from_chars(text, end, power);
    return power;
}

int clampDigits(Int64 max_decimal_digits)
{
    return static_cast<int>(std::clamp<Int64>(max_decimal_digits, 0, 1000));
}


/// The encoded polyline.

constexpr Int64 DEFAULT_POLYLINE_PRECISION = 5;

/// A value of the format is a number of 32 bits: the coordinates and their differences are limited by it.
constexpr Int64 MIN_POLYLINE_VALUE = std::numeric_limits<Int32>::min();
constexpr Int64 MAX_POLYLINE_VALUE = std::numeric_limits<Int32>::max();

/// The characters of the format are the values of five bits and of the flag of continuation (32), plus 63.
constexpr UInt32 POLYLINE_CHARACTER_OFFSET = 63;
constexpr UInt32 POLYLINE_CONTINUATION = 0x20;
constexpr UInt32 POLYLINE_CHUNK_MASK = 0x1F;

/// Ten to the power of the precision: a coordinate of the format is a whole number of it. With a power that is not
/// a number of `Float64` no coordinate could be written, and every coordinate would be read as zero.
Float64 polylineScale(Int64 precision)
{
    constexpr Int64 max_precision = std::numeric_limits<Float64>::max_exponent10;
    if (precision > max_precision)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "The precision of an encoded polyline is {}, it must not be greater than {}",
            precision, max_precision);
    return powerOfTen(precision);
}

Int64 scalePolylineCoordinate(Float64 value, Float64 scale, Int64 precision)
{
    /// `round` rounds a half away from zero, as PostGIS does. A NaN does not pass the comparison.
    const Float64 scaled = std::round(value * scale);
    if (!(scaled >= static_cast<Float64>(MIN_POLYLINE_VALUE) && scaled <= static_cast<Float64>(MAX_POLYLINE_VALUE)))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The coordinate {} is too large for an encoded polyline of the precision {}: "
            "multiplied by ten to the power of the precision it must be a number of 32 bits",
            value, precision);
    return static_cast<Int64>(scaled);
}

void appendPolylineValue(Int64 current, Int64 previous, Int64 precision, String & out)
{
    const Int64 difference = current - previous;
    if (difference < MIN_POLYLINE_VALUE || difference > MAX_POLYLINE_VALUE)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The difference of two coordinates is too large for an encoded polyline of the precision {}: "
            "multiplied by ten to the power of the precision it is {}, and it must be a number of 32 bits",
            precision, difference);

    /// The sign goes to the lowest bit, so that small negative numbers are short too.
    UInt64 value = difference < 0 ? (static_cast<UInt64>(-(difference + 1)) << 1) | 1 : static_cast<UInt64>(difference) << 1;
    while (value >= POLYLINE_CONTINUATION)
    {
        out += static_cast<char>((POLYLINE_CONTINUATION | (value & POLYLINE_CHUNK_MASK)) + POLYLINE_CHARACTER_OFFSET);
        value >>= 5;
    }
    out += static_cast<char>(value + POLYLINE_CHARACTER_OFFSET);
}

Int64 readPolylineValue(std::string_view text, size_t & pos)
{
    UInt64 value = 0;
    for (size_t shift = 0;; shift += 5)
    {
        if (pos == text.size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot read an encoded polyline: it ends in the middle of a point");

        const UInt32 byte = static_cast<UInt8>(text[pos]);
        if (byte < POLYLINE_CHARACTER_OFFSET)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Cannot read an encoded polyline: the byte {} at position {} is not of the format", byte, pos);
        ++pos;

        /// Seven chunks hold 35 bits; a value is a number of 32 bits, as PostGIS reads it.
        const UInt32 chunk = byte - POLYLINE_CHARACTER_OFFSET;
        if (shift <= 30)
            value |= static_cast<UInt64>(chunk & POLYLINE_CHUNK_MASK) << shift;
        if (shift > 30 || value > std::numeric_limits<UInt32>::max())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Cannot read an encoded polyline: the value that ends at position {} is too large", pos);

        if (chunk < POLYLINE_CONTINUATION)
            break;
    }
    return (value & 1) ? -static_cast<Int64>(value >> 1) - 1 : static_cast<Int64>(value >> 1);
}


/// SVG.

class SVGWriter
{
public:
    SVGWriter(bool relative_, int max_decimal_digits_, String & out_)
        : relative(relative_), max_decimal_digits(max_decimal_digits_), scale(powerOfTen(max_decimal_digits_)), out(out_)
    {
    }

    /// The attributes of a point: `cx="1" cy="-2"`, or `x="1" y="-2"` if relative.
    void appendPoint(const Point & point)
    {
        out += relative ? "x=\"" : "cx=\"";
        writeCoordinate(point.x, max_decimal_digits, out);
        out += relative ? "\" y=\"" : "\" cy=\"";
        writeCoordinate(-point.y, max_decimal_digits, out);
        out += '"';
    }

    /// The path of a line or of a ring: `M 0 0 L 10 0 10 -10`, or `M 0 0 l 10 0 0 -10` if relative.
    /// The path of a ring is closed with `Z`, so the point that closes the ring is not written.
    void appendPath(const Part & part, bool is_ring)
    {
        size_t size = part.size;
        if (is_ring && size > 1 && part.data[0] == part.data[size - 1])
            --size;

        if (has_paths)
            out += ' ';
        has_paths = true;

        /// The coordinates of a relative path are rounded before the differences are calculated, so that the errors
        /// of the rounding do not add up along the path. PostGIS rounds a half away from zero there, and it takes
        /// a difference from the sum of the differences that it has written, which is the previous point up to
        /// the last bits. The output is the same only if both are done the same way.
        Point position = relative ? rounded(part.data[0]) : part.data[0];
        out += "M ";
        appendCoordinates(position.x, position.y);

        if (size > 1)
            out += relative ? " l" : " L";
        for (size_t i = 1; i < size; ++i)
        {
            out += ' ';
            if (relative)
            {
                const Point current = rounded(part.data[i]);
                Point difference(current.x - position.x, current.y - position.y);
                if (!std::isfinite(difference.x) || !std::isfinite(difference.y)) [[unlikely]]
                {
                    /// The move between points at the two ends of the range of `Float64` is not a number.
                    /// It is written as two moves, a half of it each: they draw the same line. (If a coordinate
                    /// itself is not a number, there is no half either, and it is written as it is.)
                    const Point half(current.x / 2 - position.x / 2, current.y / 2 - position.y / 2);
                    if (std::isfinite(half.x) && std::isfinite(half.y))
                    {
                        appendCoordinates(half.x, half.y);
                        out += ' ';
                        position.x += half.x;
                        position.y += half.y;
                        difference = Point(current.x - position.x, current.y - position.y);
                    }
                }
                appendCoordinates(difference.x, difference.y);
                position.x += difference.x;
                position.y += difference.y;
            }
            else
                appendCoordinates(part.data[i].x, part.data[i].y);
        }

        if (is_ring)
            out += relative ? " z" : " Z";
    }

private:
    [[nodiscard]] Point rounded(const Point & point) const
    {
        return Point(rounded(point.x), rounded(point.y));
    }

    [[nodiscard]] Float64 rounded(Float64 value) const
    {
        const Float64 scaled = value * scale;
        /// The product is not a number for a coordinate at the end of the range of `Float64`, and for any coordinate
        /// if ten to the power of the digits is not a number. Such a coordinate has no digit to round: it is
        /// the rounded one (PostGIS writes `Infinity` and `NaN` in its place).
        if (!std::isfinite(scaled)) [[unlikely]]
            return value;
        return std::round(scaled) / scale;
    }

    /// The axis of the ordinates of SVG is directed down.
    void appendCoordinates(Float64 x, Float64 y)
    {
        writeCoordinate(x, max_decimal_digits, out);
        out += ' ';
        writeCoordinate(-y, max_decimal_digits, out);
    }

    const bool relative;
    const int max_decimal_digits;
    const Float64 scale;
    String & out;
    bool has_paths = false;
};

/// Appends the path data of a geometry: see `writeSVGPath`.
void appendSVGPath(const GeometryView & geometry, bool relative, int max_decimal_digits, String & out)
{
    SVGWriter writer(relative, std::clamp(max_decimal_digits, 0, 1000), out);
    const bool is_areal = geometry.dimension == Dimension::Areal;
    const bool is_points = geometry.dimension == Dimension::Pointlike;

    bool has_points = false;
    for (const Part & part : geometry.parts)
    {
        if (part.size == 0)
            continue;

        if (!is_points)
        {
            writer.appendPath(part, is_areal);
            continue;
        }

        for (size_t i = 0; i < part.size; ++i)
        {
            if (has_points)
                out += ',';
            has_points = true;
            writer.appendPoint(part.data[i]);
        }
    }
}


/// KML and GML: the same structure with different names of the elements.

struct Markup
{
    /// The opening and the closing text of every element.
    std::string_view point[2];
    std::string_view line[2];
    std::string_view polygon[2];
    std::string_view exterior[2];
    std::string_view interior[2];
    std::string_view multi_point[2];
    std::string_view point_member[2];
    std::string_view multi_line[2];
    std::string_view line_member[2];
    std::string_view multi_polygon[2];
    std::string_view polygon_member[2];
    /// Between the two coordinates of a point. The points are separated by a space.
    char coordinate_separator;
};

constexpr Markup KML =
{
    .point = {"<Point><coordinates>", "</coordinates></Point>"},
    .line = {"<LineString><coordinates>", "</coordinates></LineString>"},
    .polygon = {"<Polygon>", "</Polygon>"},
    .exterior = {"<outerBoundaryIs><LinearRing><coordinates>", "</coordinates></LinearRing></outerBoundaryIs>"},
    .interior = {"<innerBoundaryIs><LinearRing><coordinates>", "</coordinates></LinearRing></innerBoundaryIs>"},
    .multi_point = {"<MultiGeometry>", "</MultiGeometry>"},
    .point_member = {"", ""},
    .multi_line = {"<MultiGeometry>", "</MultiGeometry>"},
    .line_member = {"", ""},
    .multi_polygon = {"<MultiGeometry>", "</MultiGeometry>"},
    .polygon_member = {"", ""},
    .coordinate_separator = ',',
};

constexpr Markup GML2 =
{
    .point = {"<gml:Point><gml:coordinates>", "</gml:coordinates></gml:Point>"},
    .line = {"<gml:LineString><gml:coordinates>", "</gml:coordinates></gml:LineString>"},
    .polygon = {"<gml:Polygon>", "</gml:Polygon>"},
    .exterior = {"<gml:outerBoundaryIs><gml:LinearRing><gml:coordinates>", "</gml:coordinates></gml:LinearRing></gml:outerBoundaryIs>"},
    .interior = {"<gml:innerBoundaryIs><gml:LinearRing><gml:coordinates>", "</gml:coordinates></gml:LinearRing></gml:innerBoundaryIs>"},
    .multi_point = {"<gml:MultiPoint>", "</gml:MultiPoint>"},
    .point_member = {"<gml:pointMember>", "</gml:pointMember>"},
    .multi_line = {"<gml:MultiLineString>", "</gml:MultiLineString>"},
    .line_member = {"<gml:lineStringMember>", "</gml:lineStringMember>"},
    .multi_polygon = {"<gml:MultiPolygon>", "</gml:MultiPolygon>"},
    .polygon_member = {"<gml:polygonMember>", "</gml:polygonMember>"},
    .coordinate_separator = ',',
};

constexpr Markup GML3 =
{
    .point = {"<gml:Point><gml:pos srsDimension=\"2\">", "</gml:pos></gml:Point>"},
    .line =
    {
        "<gml:Curve><gml:segments><gml:LineStringSegment><gml:posList srsDimension=\"2\">",
        "</gml:posList></gml:LineStringSegment></gml:segments></gml:Curve>",
    },
    .polygon = {"<gml:Polygon>", "</gml:Polygon>"},
    .exterior = {"<gml:exterior><gml:LinearRing><gml:posList srsDimension=\"2\">", "</gml:posList></gml:LinearRing></gml:exterior>"},
    .interior = {"<gml:interior><gml:LinearRing><gml:posList srsDimension=\"2\">", "</gml:posList></gml:LinearRing></gml:interior>"},
    .multi_point = {"<gml:MultiPoint>", "</gml:MultiPoint>"},
    .point_member = {"<gml:pointMember>", "</gml:pointMember>"},
    .multi_line = {"<gml:MultiCurve>", "</gml:MultiCurve>"},
    .line_member = {"<gml:curveMember>", "</gml:curveMember>"},
    .multi_polygon = {"<gml:MultiSurface>", "</gml:MultiSurface>"},
    .polygon_member = {"<gml:surfaceMember>", "</gml:surfaceMember>"},
    .coordinate_separator = ' ',
};

class MarkupWriter
{
public:
    MarkupWriter(const Markup & markup_, int max_decimal_digits_, String & out_)
        : markup(markup_), max_decimal_digits(max_decimal_digits_), out(out_)
    {
    }

    /// A member without points (an empty line, a polygon without rings, a ring without points) is not written.
    void append(const GeometryView & geometry)
    {
        const auto & parts = geometry.parts;
        switch (geometry.type)
        {
            case GeometryType::Point:
                for (const Part & part : parts)
                    if (part.size != 0)
                        appendElement(markup.point, part.data, 1);
                break;

            case GeometryType::MultiPoint:
                out += markup.multi_point[0];
                for (const Part & part : parts)
                {
                    for (size_t i = 0; i < part.size; ++i)
                    {
                        out += markup.point_member[0];
                        appendElement(markup.point, part.data + i, 1);
                        out += markup.point_member[1];
                    }
                }
                out += markup.multi_point[1];
                break;

            case GeometryType::LineString:
                for (const Part & part : parts)
                    if (part.size != 0)
                        appendElement(markup.line, part.data, part.size);
                break;

            case GeometryType::MultiLineString:
                out += markup.multi_line[0];
                for (const Part & part : parts)
                {
                    if (part.size == 0)
                        continue;
                    out += markup.line_member[0];
                    appendElement(markup.line, part.data, part.size);
                    out += markup.line_member[1];
                }
                out += markup.multi_line[1];
                break;

            case GeometryType::Ring:
            case GeometryType::Box:
            case GeometryType::Polygon:
                /// All parts are the rings of one polygon, whatever their marks say.
                appendPolygon(parts, 0, parts.size(), nullptr);
                break;

            case GeometryType::MultiPolygon:
                out += markup.multi_polygon[0];
                for (size_t begin = 0; begin < parts.size();)
                {
                    size_t end = begin + 1;
                    while (end < parts.size() && !parts[end].starts_polygon)
                        ++end;
                    appendPolygon(parts, begin, end, markup.polygon_member);
                    begin = end;
                }
                out += markup.multi_polygon[1];
                break;
        }
    }

private:
    void appendElement(const std::string_view element[2], const Point * data, size_t size)
    {
        out += element[0];
        for (size_t i = 0; i < size; ++i)
        {
            if (i != 0)
                out += ' ';
            writeCoordinate(data[i].x, max_decimal_digits, out);
            out += markup.coordinate_separator;
            writeCoordinate(data[i].y, max_decimal_digits, out);
        }
        out += element[1];
    }

    /// The polygon of the rings from `begin` to `end`, inside of the element `member` if it is given.
    void appendPolygon(std::span<const Part> parts, size_t begin, size_t end, const std::string_view * member)
    {
        bool has_rings = false;
        for (size_t i = begin; i < end; ++i)
        {
            if (parts[i].size == 0)
                continue;
            if (!has_rings)
            {
                if (member)
                    out += member[0];
                out += markup.polygon[0];
            }
            appendElement(has_rings ? markup.interior : markup.exterior, parts[i].data, parts[i].size);
            has_rings = true;
        }

        if (has_rings)
        {
            out += markup.polygon[1];
            if (member)
                out += member[1];
        }
    }

    const Markup & markup;
    const int max_decimal_digits;
    String & out;
};

/// The element of GML of an empty geometry, as PostGIS writes it for a member of a collection: an element without
/// content with the name that the geometry of this type has in the version.
std::string_view emptyElementOfGML(GeometryType type, int version)
{
    switch (type)
    {
        case GeometryType::Point: return "<gml:Point/>";
        case GeometryType::MultiPoint: return "<gml:MultiPoint/>";
        case GeometryType::LineString: return version == 2 ? "<gml:LineString/>" : "<gml:Curve/>";
        case GeometryType::MultiLineString: return version == 2 ? "<gml:MultiLineString/>" : "<gml:MultiCurve/>";
        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon: return "<gml:Polygon/>";
        case GeometryType::MultiPolygon: return version == 2 ? "<gml:MultiPolygon/>" : "<gml:MultiSurface/>";
    }
    return "<gml:Polygon/>";
}


/// The degrees, minutes and seconds.

/// `D°M'S.SSS"C` with the sign of degrees of two bytes.
constexpr std::string_view DEFAULT_LAT_LON_FORMAT = "D\xC2\xB0M'S.SSS\"C";

/// What a format has a place for.
constexpr size_t DEGREES = 0;
constexpr size_t MINUTES = 1;
constexpr size_t SECONDS = 2;
constexpr size_t COMPASS = 3;
constexpr size_t LAT_LON_FIELDS = 4;

/// The limit of PostGIS. The text of a coordinate is as long as the format, or longer.
constexpr size_t MAX_LAT_LON_FORMAT_SIZE = 1024;

/// A place of a format where a number or the letter of the direction is written: `DDD.DD`, `M`, `S.SSS`, `C`.
struct LatLonToken
{
    bool present = false;
    size_t begin = 0;
    size_t end = 0;
    /// The count of the letters before the point is the least width of the number, and of the letters after it
    /// is the count of the decimal digits.
    size_t width = 0;
    size_t precision = 0;
};

using LatLonTokens = std::array<LatLonToken, LAT_LON_FIELDS>;

/// A token is a run of one of the letters `D`, `M`, `S` (in upper case) and of points, that starts with the letter:
/// `D..D` is a number of degrees with one decimal digit. `C` is one letter. The other characters are written as they are.
bool isLatLonToken(std::string_view format, size_t pos, size_t & field, LatLonToken & token)
{
    const char letter = format[pos];
    if (letter == 'D')
        field = DEGREES;
    else if (letter == 'M')
        field = MINUTES;
    else if (letter == 'S')
        field = SECONDS;
    else if (letter == 'C')
        field = COMPASS;
    else
        return false;

    token = {};
    token.present = true;
    token.begin = pos;
    token.end = pos + 1;
    if (field == COMPASS)
        return true;

    token.width = 1;
    bool after_point = false;
    for (; token.end < format.size() && (format[token.end] == letter || format[token.end] == '.'); ++token.end)
    {
        if (format[token.end] == '.')
            after_point = true;
        else if (after_point)
            ++token.precision;
        else
            ++token.width;
    }
    return true;
}

LatLonTokens parseLatLonFormat(std::string_view format)
{
    static constexpr std::string_view names[] = {"degrees (D)", "minutes (M)", "seconds (S)", "the direction (C)"};

    LatLonTokens tokens;
    for (size_t pos = 0; pos < format.size();)
    {
        size_t field = 0;
        LatLonToken token;
        if (!isLatLonToken(format, pos, field, token))
        {
            ++pos;
            continue;
        }
        if (tokens[field].present)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Wrong format '{}' of the coordinates: it has {} more than once", format, names[field]);
        tokens[field] = token;
        pos = token.end;
    }

    if (!tokens[DEGREES].present)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Wrong format '{}' of the coordinates: it has no degrees (D)", format);
    if (tokens[SECONDS].present && !tokens[MINUTES].present)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Wrong format '{}' of the coordinates: it has seconds (S) without minutes (M)", format);
    return tokens;
}

/// The number as `printf` writes it with `%*.*f`: all digits are exact, the last one is rounded (a half to even).
void appendFixed(Float64 value, size_t width, size_t precision, String & out)
{
    const size_t begin = out.size();
    writeFixedNotation(value, precision, out);

    const size_t length = out.size() - begin;
    if (length < width)
        out.insert(begin, width - length, ' ');
}

/// The result of `while (value > limit) value -= 360;`, as PostGIS brings an angle to its range, but without the loop.
/// The subtractions of the loop are exact, so the remainder is the same number.
Float64 reduceAngleAbove(Float64 value, Float64 limit)
{
    if (!(value > limit))
        return value;
    Float64 remainder = std::fmod(value, 360);
    if (remainder > limit)
        remainder -= 360;
    return remainder;
}

/// The result of `while (value < limit) value += 360;`.
Float64 reduceAngleBelow(Float64 value, Float64 limit)
{
    if (!(value < limit))
        return value;
    Float64 remainder = std::fmod(value, 360);
    if (remainder < limit)
        remainder += 360;
    /// The loop ends with `-360 + 360`, which is a positive zero, and the remainder is a negative one.
    if (remainder == 0)
        remainder = 0;
    return remainder;
}

void appendLatLon(Float64 value, bool is_latitude, std::string_view format, const LatLonTokens & tokens, String & out)
{
    /// A negative zero is not negative here, and it is written with its sign, as in PostGIS.
    const bool is_negative = value < 0;
    if (is_negative)
        value = -value;

    Float64 degrees = value;
    Float64 minutes = 0;
    Float64 seconds = 0;
    if (tokens[MINUTES].present)
    {
        minutes = std::modf(value, &degrees) * 60;
        if (tokens[SECONDS].present)
        {
            seconds = std::modf(minutes, &minutes) * 60;

            /// The seconds that are rounded to 60 are written as the next minute.
            /// (Without the seconds PostGIS writes 60 minutes; so does this function.)
            /// A number of seconds has at most 15 decimal digits in its fraction: more digits do not round it to 60.
            const size_t precision = tokens[SECONDS].precision;
            if (precision <= std::numeric_limits<Float64>::digits10)
            {
                const Float64 scale = powerOfTen(static_cast<Int64>(precision));
                if (std::round(seconds * scale) >= 60 * scale)
                {
                    seconds = 0;
                    minutes += 1;
                    if (minutes >= 60)
                    {
                        minutes = 0;
                        degrees += 1;
                    }
                }
            }
        }
    }

    /// Without the letter of the direction the degrees are negative.
    if (is_negative && !tokens[COMPASS].present)
        degrees = -degrees;

    const Float64 values[] = {degrees, minutes, seconds};

    for (size_t pos = 0; pos < format.size();)
    {
        bool is_token = false;
        for (size_t field = 0; field < LAT_LON_FIELDS; ++field)
        {
            const LatLonToken & token = tokens[field];
            if (!token.present || token.begin != pos)
                continue;

            if (field == COMPASS)
                out += is_latitude ? (is_negative ? 'S' : 'N') : (is_negative ? 'W' : 'E');
            else
                appendFixed(values[field], token.width, token.precision, out);
            pos = token.end;
            is_token = true;
            break;
        }

        if (!is_token)
        {
            out += format[pos];
            ++pos;
        }
    }
}

}


void writeEncodedPolyline(const GeometryView & geometry, Int64 precision, String & out)
{
    out.clear();

    if (geometry.type != GeometryType::LineString && geometry.type != GeometryType::MultiPoint)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "An encoded polyline is written for a geometry of the type LineString or MultiPoint only");

    if (precision < 0)
        precision = DEFAULT_POLYLINE_PRECISION;
    const Float64 scale = polylineScale(precision);

    Int64 previous_latitude = 0;
    Int64 previous_longitude = 0;
    for (const Part & part : geometry.parts)
    {
        for (size_t i = 0; i < part.size; ++i)
        {
            checkInterrupt();
            const Int64 latitude = scalePolylineCoordinate(part.data[i].y, scale, precision);
            const Int64 longitude = scalePolylineCoordinate(part.data[i].x, scale, precision);
            appendPolylineValue(latitude, previous_latitude, precision, out);
            appendPolylineValue(longitude, previous_longitude, precision, out);
            previous_latitude = latitude;
            previous_longitude = longitude;
        }
    }
}

void readEncodedPolyline(std::string_view text, Int64 precision, Geometry & geometry)
{
    geometry.clear(GeometryType::LineString);

    if (precision < 0)
        precision = DEFAULT_POLYLINE_PRECISION;
    const Float64 scale = polylineScale(precision);

    Int64 latitude = 0;
    Int64 longitude = 0;
    size_t pos = 0;
    while (pos < text.size())
    {
        checkInterrupt();
        latitude += readPolylineValue(text, pos);
        longitude += readPolylineValue(text, pos);
        if (latitude < MIN_POLYLINE_VALUE || latitude > MAX_POLYLINE_VALUE
            || longitude < MIN_POLYLINE_VALUE || longitude > MAX_POLYLINE_VALUE)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Cannot read an encoded polyline: the coordinate that ends at position {} is too large", pos);

        /// A point that repeats the previous one is not added, as in PostGIS.
        const Point point(static_cast<Float64>(longitude) / scale, static_cast<Float64>(latitude) / scale);
        if (geometry.points.empty() || !(geometry.points.back() == point))
            geometry.points.push_back(point);
    }
}

void writeSVGPath(const GeometryView & geometry, bool relative, int max_decimal_digits, String & out)
{
    out.clear();
    appendSVGPath(geometry, relative, max_decimal_digits, out);
}

void writeCollectionSVGPath(const CollectionView & collection, bool relative, int max_decimal_digits, String & out)
{
    out.clear();
    for (const GeometryView & member : collection.members)
    {
        /// A collection can be millions of empty members, which write nothing: a member is a step.
        checkInterrupt();
        if (isEmpty(member))
            continue;
        if (!out.empty())
            out += ';';
        appendSVGPath(member, relative, max_decimal_digits, out);
    }
}

bool writeKML(const GeometryView & geometry, int max_decimal_digits, String & out)
{
    out.clear();
    if (isEmpty(geometry))
        return false;
    MarkupWriter(KML, std::clamp(max_decimal_digits, 0, 1000), out).append(geometry);
    return true;
}

bool writeCollectionKML(const CollectionView & collection, int max_decimal_digits, String & out)
{
    if (!collection.is_collection)
        return writeKML(collection.members.front(), max_decimal_digits, out);

    out.clear();
    if (collection.empty())
        return false;
    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "KML cannot be written for a geometry of the type GeometryCollection: it has no element for a collection of geometries "
        "of different types, and `ST_AsKML` of PostGIS does not support it either");
}

bool writeGML(const GeometryView & geometry, int version, int max_decimal_digits, String & out, Int32 srid)
{
    out.clear();
    if (version != 2 && version != 3)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The version of GML is {}, it must be 2 or 3", version);
    if (isEmpty(geometry))
        return false;
    MarkupWriter(version == 2 ? GML2 : GML3, std::clamp(max_decimal_digits, 0, 1000), out).append(geometry);

    /// The spatial reference system is an attribute of the outermost element only. No opening tag of the markup
    /// has attributes before its first `>`, so the attribute goes there.
    if (srid > 0)
    {
        const size_t end_of_name = out.find('>');
        if (end_of_name != String::npos)
            out.insert(end_of_name, fmt::format(" srsName=\"EPSG:{}\"", srid));
    }
    return true;
}

bool writeCollectionGML(const CollectionView & collection, int version, int max_decimal_digits, String & out, Int32 srid)
{
    if (!collection.is_collection)
        return writeGML(collection.members.front(), version, max_decimal_digits, out, srid);

    out.clear();
    if (version != 2 && version != 3)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The version of GML is {}, it must be 2 or 3", version);
    if (collection.empty())
        return false;

    /// The spatial reference system is an attribute of the outermost element only.
    out += "<gml:MultiGeometry";
    if (srid > 0)
        fmt::format_to(std::back_inserter(out), " srsName=\"EPSG:{}\"", srid);
    out += '>';

    MarkupWriter writer(version == 2 ? GML2 : GML3, std::clamp(max_decimal_digits, 0, 1000), out);
    for (const GeometryView & member : collection.members)
    {
        /// A collection can be millions of empty members: a member is a step.
        checkInterrupt();
        out += "<gml:geometryMember>";
        if (isEmpty(member))
            out += emptyElementOfGML(member.type, version);
        else
            writer.append(member);
        out += "</gml:geometryMember>";
    }
    out += "</gml:MultiGeometry>";
    return true;
}

void writeLatLonText(const GeometryView & point, std::string_view format, String & out)
{
    out.clear();

    if (point.type != GeometryType::Point)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The degrees, minutes and seconds are written for a geometry of the type Point only");
    if (isEmpty(point))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The degrees, minutes and seconds cannot be written for an empty point");

    if (format.empty())
        format = DEFAULT_LAT_LON_FORMAT;
    if (format.size() > MAX_LAT_LON_FORMAT_SIZE)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "The format of the coordinates is {} bytes long, it must be at most {} bytes",
            format.size(), MAX_LAT_LON_FORMAT_SIZE);
    const LatLonTokens tokens = parseLatLonFormat(format);

    Float64 longitude = 0;
    Float64 latitude = 0;
    for (const Part & part : point.parts)
    {
        if (part.size != 0)
        {
            longitude = part.data[0].x;
            latitude = part.data[0].y;
            break;
        }
    }
    if (!std::isfinite(longitude) || !std::isfinite(latitude))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The degrees, minutes and seconds cannot be written for a point with the coordinates {} {}", longitude, latitude);

    /// A latitude outside of [-90, 90] is taken as a way over a pole, where the longitude changes to the opposite one:
    /// the point with the latitude 100 is the point with the latitude 80 on the other side of the Earth.
    latitude = reduceAngleBelow(reduceAngleAbove(latitude, 270), -270);
    if (latitude > 90)
    {
        latitude = 180 - latitude;
        longitude += 180;
    }
    else if (latitude < -90)
    {
        latitude = -180 - latitude;
        longitude += 180;
    }
    longitude = reduceAngleBelow(reduceAngleAbove(longitude, 180), -180);

    appendLatLon(latitude, true, format, tokens, out);
    out += ' ';
    appendLatLon(longitude, false, format, tokens, out);
}


void asEncodedPolyline(const GeometryView & geometry, String & out)
{
    writeEncodedPolyline(geometry, DEFAULT_POLYLINE_PRECISION, out);
}

void asEncodedPolylineWithPrecision(const GeometryView & geometry, Int64 precision, String & out)
{
    writeEncodedPolyline(geometry, precision, out);
}

void lineFromEncodedPolyline(std::string_view text, Geometry & result)
{
    readEncodedPolyline(text, DEFAULT_POLYLINE_PRECISION, result);
}

void lineFromEncodedPolylineWithPrecision(std::string_view text, Int64 precision, Geometry & result)
{
    readEncodedPolyline(text, precision, result);
}

void asSVG(const CollectionView & geometry, String & out)
{
    writeCollectionSVGPath(geometry, false, 15, out);
}

void asSVGRelative(const CollectionView & geometry, Int64 relative, String & out)
{
    writeCollectionSVGPath(geometry, relative != 0, 15, out);
}

void asSVGWithDigits(const CollectionView & geometry, Int64 relative, Int64 max_decimal_digits, String & out)
{
    writeCollectionSVGPath(geometry, relative != 0, clampDigits(max_decimal_digits), out);
}

bool asKML(const CollectionView & geometry, String & out)
{
    return writeCollectionKML(geometry, 15, out);
}

bool asKMLWithDigits(const CollectionView & geometry, Int64 max_decimal_digits, String & out)
{
    return writeCollectionKML(geometry, clampDigits(max_decimal_digits), out);
}

bool asGML(const CollectionView & geometry, Int32 srid, String & out)
{
    return writeCollectionGML(geometry, 2, 15, out, srid);
}

bool asGMLWithDigits(const CollectionView & geometry, Int32 srid, Int64 max_decimal_digits, String & out)
{
    return writeCollectionGML(geometry, 2, clampDigits(max_decimal_digits), out, srid);
}

bool asGMLOfVersion(Int64 version, const CollectionView & geometry, Int32 srid, String & out)
{
    return asGMLOfVersionWithDigits(version, geometry, srid, 15, out);
}

bool asGMLOfVersionWithDigits(Int64 version, const CollectionView & geometry, Int32 srid, Int64 max_decimal_digits, String & out)
{
    /// A version that is not a number of `int` is not 2 or 3 either: 0 is refused in its place.
    const int checked_version = version == 2 || version == 3 ? static_cast<int>(version) : 0;
    if (checked_version == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The version of GML is {}, it must be 2 or 3", version);
    return writeCollectionGML(geometry, checked_version, clampDigits(max_decimal_digits), out, srid);
}

void asLatLonText(const GeometryView & point, String & out)
{
    writeLatLonText(point, {}, out);
}

void asLatLonTextWithFormat(const GeometryView & point, std::string_view format, String & out)
{
    writeLatLonText(point, format, out);
}

}

}
