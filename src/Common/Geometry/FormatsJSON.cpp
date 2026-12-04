#include <Common/Geometry/FormatsJSON.h>

#include <Common/Exception.h>
#include <Common/Geometry/Formats.h>
#include <Common/Geometry/Interrupt.h>

#include <fast_float/fast_float.h>
#include <fmt/format.h>

#include <algorithm>
#include <cmath>
#include <cstring>
#include <iterator>
#include <limits>
#include <span>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_PARSE_TEXT;
}

namespace Geo
{

namespace
{

/// The writer.

/// The most digits after the decimal point: a `Float64` has no more of them, every digit after is a zero.
constexpr int MAX_DIGITS = static_cast<int>(MAX_FRACTION_DIGITS);

/// The digits of `printf` when the precision is not given, which is what a negative one means to it.
constexpr int DEFAULT_DIGITS_OF_PRINTF = 6;

struct BoundingBox
{
    Float64 min_x = 0;
    Float64 min_y = 0;
    Float64 max_x = 0;
    Float64 max_y = 0;
    bool is_empty = true;
};

/// The bounding box of a line, of a ring or of a point as PostGIS calculates it. For finite coordinates it is
/// the smallest and the largest of them. The form of the comparisons matters only for a NaN, and it is the one
/// of PostGIS, so that the box is the same in that case too.
BoundingBox boxOfPoints(const Point * data, size_t size)
{
    BoundingBox box;
    box.is_empty = false;
    box.min_x = box.max_x = data[0].x;
    box.min_y = box.max_y = data[0].y;
    forEachIndexWithInterrupt(1, size, [&](size_t i)
    {
        box.min_x = box.min_x < data[i].x ? box.min_x : data[i].x;
        box.max_x = box.max_x > data[i].x ? box.max_x : data[i].x;
        box.min_y = box.min_y < data[i].y ? box.min_y : data[i].y;
        box.max_y = box.max_y > data[i].y ? box.max_y : data[i].y;
    });
    return box;
}

/// The box of a multi-geometry is the box of its first member that is extended by the boxes of the other ones.
void extendBox(BoundingBox & box, const BoundingBox & member)
{
    if (box.is_empty)
    {
        box = member;
        return;
    }
    box.min_x = std::min(box.min_x, member.min_x);
    box.max_x = std::max(box.max_x, member.max_x);
    box.min_y = std::min(box.min_y, member.min_y);
    box.max_y = std::max(box.max_y, member.max_y);
}

BoundingBox boundingBox(const GeometryView & geometry)
{
    BoundingBox box;
    const auto & parts = geometry.parts;
    switch (geometry.type)
    {
        case GeometryType::Point:
        case GeometryType::MultiPoint:
            /// Every point is a member. A part is a step of the loops over the parts here and below:
            /// a geometry can have millions of them.
            for (const Part & part : parts)
            {
                checkInterrupt();
                for (size_t i = 0; i < part.size; ++i)
                {
                    checkInterruptAtStep(i);
                    extendBox(box, boxOfPoints(part.data + i, 1));
                }
                /// The points of a part that is shorter than the period of the looks.
                checkInterruptAfterPass(part.size);
            }
            break;

        case GeometryType::LineString:
        case GeometryType::MultiLineString:
            for (const Part & part : parts)
            {
                checkInterrupt();
                if (part.size != 0)
                    extendBox(box, boxOfPoints(part.data, part.size));
            }
            break;

        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon:
            /// The box of a polygon is the box of its exterior ring: the first ring that is written.
            for (const Part & part : parts)
            {
                checkInterrupt();
                if (part.size != 0)
                {
                    box = boxOfPoints(part.data, part.size);
                    break;
                }
            }
            break;

        case GeometryType::MultiPolygon:
        {
            bool polygon_has_ring = false;
            for (const Part & part : parts)
            {
                checkInterrupt();
                if (part.starts_polygon)
                    polygon_has_ring = false;
                if (part.size != 0 && !polygon_has_ring)
                {
                    polygon_has_ring = true;
                    extendBox(box, boxOfPoints(part.data, part.size));
                }
            }
            break;
        }
    }
    return box;
}

void appendPosition(const Point & point, int max_decimal_digits, String & out)
{
    out += '[';
    writeCoordinate(point.x, max_decimal_digits, out);
    out += ',';
    writeCoordinate(point.y, max_decimal_digits, out);
    out += ']';
}

/// `[[x,y],[x,y]]`
void appendPositions(PointsView points, int max_decimal_digits, String & out)
{
    out += '[';
    for (size_t i = 0; i < points.size(); ++i)
    {
        if (i != 0)
            out += ',';
        appendPosition(points[i], max_decimal_digits, out);
    }
    out += ']';
}

/// The rings of a polygon. A ring without points is not written: neither the format nor PostGIS has it.
void appendRings(std::span<const Part> rings, int max_decimal_digits, String & out)
{
    out += '[';
    bool has_rings = false;
    for (const Part & ring : rings)
    {
        /// The coordinates are counted where they are written, and a ring without points writes nothing.
        checkInterrupt();
        if (ring.size == 0)
            continue;
        if (has_rings)
            out += ',';
        has_rings = true;
        appendPositions(ring.points(), max_decimal_digits, out);
    }
    out += ']';
}

void appendCoordinates(const GeometryView & geometry, int max_decimal_digits, String & out)
{
    /// Also a multi-line of empty lines and a multi-polygon of empty polygons, as in PostGIS.
    if (isEmpty(geometry))
    {
        out += "[]";
        return;
    }

    const auto & parts = geometry.parts;
    switch (geometry.type)
    {
        case GeometryType::Point:
            for (const Part & part : parts)
            {
                checkInterrupt();
                if (part.size != 0)
                {
                    appendPosition(part.data[0], max_decimal_digits, out);
                    break;
                }
            }
            break;

        case GeometryType::MultiPoint:
        {
            out += '[';
            bool has_points = false;
            for (const Part & part : parts)
            {
                checkInterrupt();
                for (size_t i = 0; i < part.size; ++i)
                {
                    if (has_points)
                        out += ',';
                    has_points = true;
                    appendPosition(part.data[i], max_decimal_digits, out);
                }
            }
            out += ']';
            break;
        }

        case GeometryType::LineString:
            for (const Part & part : parts)
            {
                checkInterrupt();
                if (part.size != 0)
                {
                    appendPositions(part.points(), max_decimal_digits, out);
                    break;
                }
            }
            break;

        case GeometryType::MultiLineString:
            out += '[';
            for (size_t i = 0; i < parts.size(); ++i)
            {
                checkInterrupt();
                if (i != 0)
                    out += ',';
                appendPositions(parts[i].points(), max_decimal_digits, out);
            }
            out += ']';
            break;

        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon:
            /// All parts are the rings of one polygon, whatever their marks say.
            appendRings(parts, max_decimal_digits, out);
            break;

        case GeometryType::MultiPolygon:
            out += '[';
            for (size_t begin = 0; begin < parts.size();)
            {
                checkInterrupt();
                size_t polygon_end = begin + 1;
                while (polygon_end < parts.size() && !parts[polygon_end].starts_polygon)
                    ++polygon_end;
                checkInterruptAfterPass(polygon_end - begin);
                if (begin != 0)
                    out += ',';
                appendRings(parts.subspan(begin, polygon_end - begin), max_decimal_digits, out);
                begin = polygon_end;
            }
            out += ']';
            break;
    }
}

std::string_view nameOfType(GeometryType type)
{
    switch (type)
    {
        case GeometryType::Point: return "Point";
        case GeometryType::MultiPoint: return "MultiPoint";
        case GeometryType::LineString: return "LineString";
        case GeometryType::MultiLineString: return "MultiLineString";
        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon: return "Polygon";
        case GeometryType::MultiPolygon: return "MultiPolygon";
    }
    return "Polygon";
}

/// The argument of SQL as the number of digits: a negative one stays negative, which `writeGeoJSON` tells from zero.
int clampDigits(Int64 max_decimal_digits)
{
    return static_cast<int>(std::clamp<Int64>(max_decimal_digits, -1, MAX_DIGITS));
}


/// The reader.

bool isWhitespace(char c)
{
    return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}

bool isDigit(char c)
{
    return c >= '0' && c <= '9';
}

/// The value of a hexadecimal digit, or -1.
int hexadecimalValue(char c)
{
    if (c >= '0' && c <= '9')
        return c - '0';
    if (c >= 'a' && c <= 'f')
        return c - 'a' + 10;
    if (c >= 'A' && c <= 'F')
        return c - 'A' + 10;
    return -1;
}

char toLowerCase(char c)
{
    return c >= 'A' && c <= 'Z' ? static_cast<char>(c - 'A' + 'a') : c;
}

/// `lower` is in lower case; the letters of ASCII are compared without regard to case.
bool equalsIgnoreCase(std::string_view text, std::string_view lower)
{
    if (text.size() != lower.size())
        return false;
    for (size_t i = 0; i < text.size(); ++i)
        if (toLowerCase(text[i]) != lower[i])
            return false;
    return true;
}

/// The digits of a hexadecimal number of C after `0x`, such as `1.8p3`, as a whole. A digit after the point is
/// 1/16 of the one before it, and the number after `p` is a power of two in decimal digits.
bool parseHexadecimalNumber(std::string_view text, Float64 & value)
{
    /// Fifteen digits are 60 bits, more than a `Float64` has. If digits are left behind, the lowest bit says
    /// whether they are zeros, so that the number is rounded the right way when it becomes a `Float64`.
    constexpr size_t max_significant_digits = 15;
    constexpr Int64 max_exponent = 1000000;

    UInt64 mantissa = 0;
    size_t significant_digits = 0;
    bool has_digits = false;
    bool has_point = false;
    bool has_dropped_bits = false;
    Int64 exponent = 0;

    size_t pos = 0;
    for (; pos < text.size(); ++pos)
    {
        if (text[pos] == '.' && !has_point)
        {
            has_point = true;
            continue;
        }
        const int digit = hexadecimalValue(text[pos]);
        if (digit < 0)
            break;
        has_digits = true;
        if (significant_digits < max_significant_digits)
        {
            mantissa = mantissa * 16 + static_cast<UInt64>(digit);
            if (mantissa != 0)
                ++significant_digits;
            if (has_point)
                exponent -= 4;
        }
        else
        {
            has_dropped_bits |= digit != 0;
            if (!has_point)
                exponent += 4;
        }
    }
    if (!has_digits)
        return false;

    if (pos < text.size() && (text[pos] == 'p' || text[pos] == 'P'))
    {
        ++pos;
        bool is_negative = false;
        if (pos < text.size() && (text[pos] == '-' || text[pos] == '+'))
        {
            is_negative = text[pos] == '-';
            ++pos;
        }
        if (pos == text.size() || !isDigit(text[pos]))
            return false;
        Int64 power = 0;
        for (; pos < text.size() && isDigit(text[pos]); ++pos)
            power = std::min<Int64>(power * 10 + (text[pos] - '0'), max_exponent);
        exponent += is_negative ? -power : power;
    }
    if (pos != text.size())
        return false;

    if (has_dropped_bits)
        mantissa |= 1;
    value = std::ldexp(static_cast<Float64>(mantissa), static_cast<int>(std::clamp<Int64>(exponent, -max_exponent, max_exponent)));
    return true;
}

/// A decimal number as a whole: `1`, `1.`, `.5`, `1.5e-3`. It is the form that the function `strtod` of C reads.
bool parseDecimalNumber(std::string_view text, Float64 & value)
{
    size_t pos = 0;
    while (pos < text.size() && isDigit(text[pos]))
        ++pos;
    bool has_digits = pos != 0;
    if (pos < text.size() && text[pos] == '.')
    {
        ++pos;
        const size_t fraction_begin = pos;
        while (pos < text.size() && isDigit(text[pos]))
            ++pos;
        has_digits |= pos != fraction_begin;
    }
    if (!has_digits)
        return false;

    if (pos < text.size() && (text[pos] == 'e' || text[pos] == 'E'))
    {
        ++pos;
        if (pos < text.size() && (text[pos] == '-' || text[pos] == '+'))
            ++pos;
        if (pos == text.size() || !isDigit(text[pos]))
            return false;
        while (pos < text.size() && isDigit(text[pos]))
            ++pos;
    }
    if (pos != text.size())
        return false;

    /// The syntax is checked above, so only the range can be wrong: then the number is the infinity or zero.
    const auto res = fast_float::from_chars(text.data(), text.data() + text.size(), value);
    return res.ptr == text.data() + text.size() && (res.ec == std::errc() || res.ec == std::errc::result_out_of_range);
}

/// A coordinate that is written as a string, as PostGIS reads it: it is what the function `strtod` of C reads from
/// a string of C (so the string ends at a zero character), if that is the whole string, and zero otherwise.
/// A number that is too large is zero too.
Float64 coordinateFromString(std::string_view text)
{
    text = text.substr(0, text.find('\0'));

    size_t pos = 0;
    while (pos < text.size() && (isWhitespace(text[pos]) || text[pos] == '\v' || text[pos] == '\f'))
        ++pos;
    text.remove_prefix(pos);

    Float64 value = 0;
    bool is_overflow = false;
    if (!parseNumberOfC(text, value, is_overflow) || is_overflow)
        return 0;
    return value;
}

/// A string that is compared with the names of the format: the name of a member or of a type. It is cut at a zero
/// character, as the strings of C that PostGIS compares, and a string that is longer than every name is only
/// known to be long.
struct ShortString
{
    static constexpr size_t capacity = 24;

    char data[capacity] = {};
    size_t size = 0;
    bool is_cut = false;
    bool is_long = false;

    void operator()(char c)
    {
        if (is_cut)
            return;
        if (c == '\0')
            is_cut = true;
        else if (size == capacity)
            is_long = true;
        else
            data[size++] = c;
    }

    [[nodiscard]] std::string_view view() const { return std::string_view(data, size); }
};

/// The reader works in two steps. The first one checks that the whole text is JSON, by its grammar, with a limit
/// on the depth. The second one looks for the members of the object and reads the coordinates from the text that
/// is known to be correct, so it has no errors of syntax to report; it still does not read beyond the end of
/// the text whatever the text is. Every step reads every character a limited number of times.
class GeoJSONReader
{
public:
    GeoJSONReader(std::string_view text, Geometry & geometry_)
        : begin(text.data()), pos(text.data()), end(text.data() + text.size()), geometry(geometry_)
    {
    }

    void read()
    {
        skipWhitespace();
        validateValue(0);
        skipWhitespace();
        if (pos != end)
            fail("unexpected characters after the value");

        pos = begin;
        skipWhitespace();
        readGeometry();
    }

private:
    const char * begin;
    const char * pos;
    const char * end;
    Geometry & geometry;

    /// The memory for a coordinate that is written as a string.
    String string_buffer;

    [[noreturn]] void fail(const char * description) const
    {
        throw Exception(
            ErrorCodes::CANNOT_PARSE_TEXT,
            "Cannot parse a geometry from GeoJSON: {} at position {}", description, static_cast<size_t>(pos - begin));
    }

    [[noreturn]] static void failGeometry(const char * description)
    {
        throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Cannot parse a geometry from GeoJSON: {}", description);
    }

    [[nodiscard]] char peek() const { return pos != end ? *pos : '\0'; }

    void skipWhitespace()
    {
        if (pos == end || !isWhitespace(*pos))
            return;

        /// The text is gone through three times, and a run of whitespace can be nearly all of it.
        const char * const whitespace_begin = pos;
        do
        {
            ++pos;
        } while (pos != end && isWhitespace(*pos));
        checkInterruptAfterToken(static_cast<size_t>(pos - whitespace_begin));
    }

    bool tryChar(char c)
    {
        if (pos == end || *pos != c)
            return false;
        ++pos;
        return true;
    }


    /// The first step: the grammar of JSON (RFC 8259).

    /// `depth` is the number of the arrays and the objects that the value is inside of. The functions call each
    /// other not deeper than the limit of it.
    void validateValue(size_t depth)
    {
        checkInterrupt();
        if (depth >= GEOJSON_MAX_DEPTH)
            fail("the arrays and the objects are nested too deep");
        if (pos == end)
            fail("unexpected end of the text");

        switch (*pos)
        {
            case '{':
                validateObject(depth);
                break;
            case '[':
                validateArray(depth);
                break;
            case '"':
                validateString();
                break;
            case 't':
                validateLiteral("true");
                break;
            case 'f':
                validateLiteral("false");
                break;
            case 'n':
                validateLiteral("null");
                break;
            default:
                validateNumber();
                break;
        }
    }

    void validateObject(size_t depth)
    {
        ++pos;
        skipWhitespace();
        if (tryChar('}'))
            return;

        while (true)
        {
            if (peek() != '"')
                fail("expected the name of a member in double quotes");
            validateString();
            skipWhitespace();
            if (!tryChar(':'))
                fail("expected ':' after the name of a member");
            skipWhitespace();
            validateValue(depth + 1);
            skipWhitespace();
            if (tryChar('}'))
                return;
            if (!tryChar(','))
                fail("expected ',' or '}' after a member of an object");
            skipWhitespace();
        }
    }

    void validateArray(size_t depth)
    {
        ++pos;
        skipWhitespace();
        if (tryChar(']'))
            return;

        while (true)
        {
            validateValue(depth + 1);
            skipWhitespace();
            if (tryChar(']'))
                return;
            if (!tryChar(','))
                fail("expected ',' or ']' after an element of an array");
            skipWhitespace();
        }
    }

    void validateString()
    {
        const char * const string_begin = pos;
        ++pos;
        while (true)
        {
            if (pos == end)
                fail("unexpected end of the text inside of a string");

            const char c = *pos;
            if (c == '"')
            {
                ++pos;
                checkInterruptAfterToken(static_cast<size_t>(pos - string_begin));
                return;
            }
            if (static_cast<unsigned char>(c) < 0x20)
                fail("a control character inside of a string");
            ++pos;
            if (c != '\\')
                continue;

            if (pos == end)
                fail("unexpected end of the text inside of a string");
            const char escape = *pos;
            switch (escape)
            {
                case '"':
                case '\\':
                case '/':
                case 'b':
                case 'f':
                case 'n':
                case 'r':
                case 't':
                    ++pos;
                    break;
                case 'u':
                    ++pos;
                    for (size_t i = 0; i < 4; ++i)
                    {
                        if (pos == end || hexadecimalValue(*pos) < 0)
                            fail("expected four hexadecimal digits after \\u");
                        ++pos;
                    }
                    break;
                default:
                    fail("unknown escape sequence inside of a string");
            }
        }
    }

    void validateLiteral(std::string_view literal)
    {
        if (static_cast<size_t>(end - pos) < literal.size() || memcmp(pos, literal.data(), literal.size()) != 0)
            fail("expected a value");
        pos += literal.size();
    }

    /// `-? (0 | [1-9][0-9]*) (\.[0-9]+)? ([eE][+-]?[0-9]+)?`
    void validateNumber()
    {
        const bool has_minus = tryChar('-');
        if (pos == end || !isDigit(*pos))
            fail(has_minus ? "expected a digit after '-'" : "expected a value");

        /// No digit follows a leading zero: the caller finds it in the place of a comma or of a bracket.
        if (*pos == '0')
            ++pos;
        else
            while (pos != end && isDigit(*pos))
                ++pos;

        if (tryChar('.'))
        {
            if (pos == end || !isDigit(*pos))
                fail("expected a digit after the decimal point");
            while (pos != end && isDigit(*pos))
                ++pos;
        }

        if (tryChar('e') || tryChar('E'))
        {
            if (!tryChar('-'))
                tryChar('+');
            if (pos == end || !isDigit(*pos))
                fail("expected a digit in the exponent");
            while (pos != end && isDigit(*pos))
                ++pos;
        }
    }


    /// The second step. The text is JSON, `pos` is at the first character of a value when a function is called,
    /// and after the value when it returns.

    /// A string without its content.
    void skipString()
    {
        const char * const string_begin = pos;
        ++pos;
        while (pos != end && *pos != '"')
        {
            if (*pos == '\\' && end - pos > 1)
                ++pos;
            ++pos;
        }
        if (pos != end)
            ++pos;
        checkInterruptAfterToken(static_cast<size_t>(pos - string_begin));
    }

    /// A number, `true`, `false` or `null`.
    void skipScalar()
    {
        const char * const scalar_begin = pos;
        while (pos != end && !isWhitespace(*pos) && *pos != ',' && *pos != ']' && *pos != '}')
            ++pos;
        checkInterruptAfterToken(static_cast<size_t>(pos - scalar_begin));
    }

    /// A value of any kind. Only the strings and the brackets are looked at: no function is called for a nested value.
    void skipValue()
    {
        const char first = peek();
        if (first == '"')
        {
            skipString();
            return;
        }
        if (first != '[' && first != '{')
        {
            skipScalar();
            return;
        }

        size_t depth = 0;
        while (pos != end)
        {
            const char c = *pos;
            if (c == '"')
            {
                skipString();
                continue;
            }
            ++pos;
            if (c == '[' || c == '{')
            {
                /// A member that is not of a geometry can be all of the text: an array or an object is a step.
                checkInterrupt();
                ++depth;
            }
            else if (c == ']' || c == '}')
            {
                if (depth <= 1)
                    return;
                --depth;
            }
        }
    }

    /// Passes the characters of the string at `pos` to `sink`, with the escape sequences replaced by what they mean,
    /// in UTF-8. A half of a surrogate pair without the other half is U+FFFD, as in PostGIS.
    template <typename Sink>
    void decodeString(Sink && sink)
    {
        const char * const string_begin = pos;
        ++pos;
        while (pos != end && *pos != '"')
        {
            const char c = *pos;
            ++pos;
            if (c != '\\' || pos == end)
            {
                sink(c);
                continue;
            }

            const char escape = *pos;
            ++pos;
            switch (escape)
            {
                case 'b':
                    sink('\b');
                    break;
                case 'f':
                    sink('\f');
                    break;
                case 'n':
                    sink('\n');
                    break;
                case 'r':
                    sink('\r');
                    break;
                case 't':
                    sink('\t');
                    break;
                case 'u':
                {
                    UInt32 code_point = readCodeUnit();
                    if (code_point >= 0xD800 && code_point <= 0xDBFF && end - pos >= 6 && pos[0] == '\\' && pos[1] == 'u')
                    {
                        const char * after_first = pos;
                        pos += 2;
                        const UInt32 second = readCodeUnit();
                        if (second >= 0xDC00 && second <= 0xDFFF)
                            code_point = 0x10000 + ((code_point - 0xD800) << 10) + (second - 0xDC00);
                        else
                            pos = after_first;
                    }
                    if (code_point >= 0xD800 && code_point <= 0xDFFF)
                        code_point = 0xFFFD;
                    encodeUTF8(code_point, sink);
                    break;
                }
                default:
                    /// A quote, a slash or a backslash.
                    sink(escape);
                    break;
            }
        }
        if (pos != end)
            ++pos;
        checkInterruptAfterToken(static_cast<size_t>(pos - string_begin));
    }

    /// The four hexadecimal digits after `\u`.
    UInt32 readCodeUnit()
    {
        UInt32 value = 0;
        for (size_t i = 0; i < 4 && pos != end && hexadecimalValue(*pos) >= 0; ++i, ++pos)
            value = value * 16 + static_cast<UInt32>(hexadecimalValue(*pos));
        return value;
    }

    template <typename Sink>
    static void encodeUTF8(UInt32 code_point, Sink && sink)
    {
        if (code_point < 0x80)
        {
            sink(static_cast<char>(code_point));
        }
        else if (code_point < 0x800)
        {
            sink(static_cast<char>(0xC0 | (code_point >> 6)));
            sink(static_cast<char>(0x80 | (code_point & 0x3F)));
        }
        else if (code_point < 0x10000)
        {
            sink(static_cast<char>(0xE0 | (code_point >> 12)));
            sink(static_cast<char>(0x80 | ((code_point >> 6) & 0x3F)));
            sink(static_cast<char>(0x80 | (code_point & 0x3F)));
        }
        else
        {
            sink(static_cast<char>(0xF0 | (code_point >> 18)));
            sink(static_cast<char>(0x80 | ((code_point >> 12) & 0x3F)));
            sink(static_cast<char>(0x80 | ((code_point >> 6) & 0x3F)));
            sink(static_cast<char>(0x80 | (code_point & 0x3F)));
        }
    }

    ShortString readShortString()
    {
        ShortString res;
        decodeString(res);
        return res;
    }

    /// A member of an object that is looked for by its name.
    struct Member
    {
        explicit Member(std::string_view name_) : name(name_) {}

        /// In lower case.
        std::string_view name;
        /// The name as it is written in the object the first time.
        ShortString spelling;
        /// The value, or null if the object has no such member.
        const char * value = nullptr;

        /// A member with the value `null` is a missing one.
        [[nodiscard]] bool isPresent() const { return value && *value != 'n'; }
    };

    /// Finds the members of the object at `pos` as PostGIS does it. A member is found by its name in any letter
    /// case. If there are several of them, the one that is written first counts, with the last value of the ones
    /// that are written in exactly the same way (it replaces the previous values in the object that PostGIS builds).
    /// Returns false if the object is empty.
    bool findMembers(std::span<Member> members)
    {
        ++pos;
        skipWhitespace();
        if (peek() == '}')
            return false;

        while (pos != end)
        {
            checkInterrupt();
            const ShortString name = readShortString();
            skipWhitespace();
            tryChar(':');
            skipWhitespace();

            if (!name.is_long)
            {
                for (Member & member : members)
                {
                    if (!member.value)
                    {
                        if (!equalsIgnoreCase(name.view(), member.name))
                            continue;
                        member.spelling = name;
                        member.value = pos;
                    }
                    else if (name.view() == member.spelling.view())
                    {
                        member.value = pos;
                    }
                }
            }

            skipValue();
            skipWhitespace();
            if (!tryChar(','))
                break;
            skipWhitespace();
        }
        return true;
    }

    /// Moves into the array at `pos`: to its first element. Returns false if it is empty; then `pos` is after it.
    bool enterArray()
    {
        ++pos;
        skipWhitespace();
        return !tryChar(']');
    }

    /// Moves from the end of an element of an array to the next one. Returns false if it was the last one;
    /// then `pos` is after the array. It is called for every coordinate, so it is always inlined into the loops
    /// over the elements: as a function that is called it costs these loops a twentieth of their time.
    ALWAYS_INLINE bool nextElement()
    {
        /// Every element of every array is a step: a coordinate, an empty array, a value that is skipped.
        checkInterrupt();
        skipWhitespace();
        if (tryChar(','))
        {
            skipWhitespace();
            return pos != end;
        }
        tryChar(']');
        return false;
    }

    Float64 readCoordinate()
    {
        switch (peek())
        {
            case '"':
                string_buffer.clear();
                decodeString([this](char c) { string_buffer += c; });
                return coordinateFromString(string_buffer);
            case 't':
                skipScalar();
                return 1;
            case 'f':
            case 'n':
            case '[':
            case '{':
                skipValue();
                return 0;
            default:
            {
                const char * number_begin = pos;
                skipScalar();
                Float64 value = 0;
                /// The number is of the grammar of JSON, so only its range can be wrong: a number that is too large
                /// is the infinity and a number that is too small is zero.
                const auto res = fast_float::from_chars(number_begin, pos, value);
                if (res.ptr != pos || (res.ec != std::errc() && res.ec != std::errc::result_out_of_range))
                    fail("cannot parse a number");
                return value;
            }
        }
    }

    /// A position: an array of the coordinates of a point. The coordinates after the second one are dropped.
    /// Returns false for an empty array, which is a position that is skipped.
    bool readPosition(Point & point)
    {
        if (peek() != '[')
            failGeometry("a position is not an array: the member 'coordinates' is not nested as deep as its type needs");

        size_t count = 0;
        for (bool has_element = enterArray(); has_element; has_element = nextElement())
        {
            if (count == 0)
                point.x = readCoordinate();
            else if (count == 1)
                point.y = readCoordinate();
            else
                skipValue();
            ++count;
        }

        if (count == 1)
            failGeometry("a position has only one coordinate");
        return count != 0;
    }

    /// The positions of a line or of a ring. Returns false if the array has no elements.
    bool readPositions()
    {
        bool has_elements = false;
        for (bool has_element = enterArray(); has_element; has_element = nextElement())
        {
            has_elements = true;
            Point point;
            if (readPosition(point))
                geometry.add(point);
        }
        return has_elements;
    }

    /// The rings of a polygon. A ring without positions is skipped. If it is the first ring, the polygon is empty,
    /// as in PostGIS, which also does not look at the other rings if the first one is an empty array, and checks
    /// them if it is an array of empty positions.
    void readRings()
    {
        const size_t points_before = geometry.points.size();
        const size_t parts_before = geometry.part_ends.size();

        bool is_first = true;
        bool is_empty = false;
        for (bool has_element = enterArray(); has_element; has_element = nextElement())
        {
            if (peek() != '[')
                failGeometry("a ring of a polygon is not an array");

            const size_t ring_begin = geometry.points.size();
            const bool has_elements = readPositions();
            if (geometry.points.size() != ring_begin)
            {
                geometry.endPart();
            }
            else if (is_first)
            {
                is_empty = true;
                if (!has_elements)
                {
                    while (nextElement())
                        skipValue();
                    break;
                }
            }
            is_first = false;
        }

        if (is_empty)
        {
            geometry.points.resize(points_before);
            geometry.part_ends.resize(parts_before);
        }
    }

    void readGeometry()
    {
        if (peek() != '{')
            failGeometry("the text is not an object");

        Member members[] = {Member("type"), Member("coordinates"), Member("crs")};
        const Member & type = members[0];
        const Member & coordinates = members[1];
        const Member & crs = members[2];
        findMembers(members);

        if (!type.isPresent())
            failGeometry("the object has no member 'type'");
        geometry.clear(readType(type.value));

        if (crs.isPresent())
            checkCRS(crs.value);

        if (!coordinates.isPresent())
            failGeometry("the object has no member 'coordinates'");
        pos = coordinates.value;
        if (peek() != '[')
            failGeometry("the member 'coordinates' is not an array");

        switch (geometry.type)
        {
            case GeometryType::Point:
            {
                Point point;
                if (readPosition(point))
                    geometry.add(point);
                break;
            }

            case GeometryType::MultiPoint:
            case GeometryType::LineString:
                readPositions();
                break;

            case GeometryType::MultiLineString:
                for (bool has_element = enterArray(); has_element; has_element = nextElement())
                {
                    if (peek() != '[')
                        failGeometry("a line of a multi-line is not an array");
                    readPositions();
                    geometry.endPart();
                }
                break;

            case GeometryType::Polygon:
                readRings();
                break;

            case GeometryType::MultiPolygon:
                for (bool has_element = enterArray(); has_element; has_element = nextElement())
                {
                    /// What is not an array in the place of a polygon is skipped by PostGIS.
                    if (peek() != '[')
                    {
                        skipValue();
                        continue;
                    }
                    readRings();
                    geometry.endPolygon();
                }
                break;

            case GeometryType::Ring:
            case GeometryType::Box:
                break;
        }

        /// A geometry of empty members only is a geometry without members.
        if (geometry.points.empty())
            geometry.clear();
    }

    GeometryType readType(const char * value)
    {
        static constexpr std::pair<std::string_view, GeometryType> types[] = {
            {"point", GeometryType::Point},
            {"linestring", GeometryType::LineString},
            {"polygon", GeometryType::Polygon},
            {"multipoint", GeometryType::MultiPoint},
            {"multilinestring", GeometryType::MultiLineString},
            {"multipolygon", GeometryType::MultiPolygon},
        };

        if (*value != '"')
            failGeometry("the member 'type' is not a string");
        pos = value;
        const ShortString name = readShortString();
        if (!name.is_long)
        {
            for (const auto & [type_name, type] : types)
                if (equalsIgnoreCase(name.view(), type_name))
                    return type;

            if (equalsIgnoreCase(name.view(), "geometrycollection"))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Geometries of the type GeometryCollection are not supported");
            if (equalsIgnoreCase(name.view(), "feature") || equalsIgnoreCase(name.view(), "featurecollection"))
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "A GeoJSON object of the type {} is not a geometry: a geometry is the member 'geometry' of a Feature",
                    name.view());
        }
        failGeometry("the member 'type' is not the name of a geometry type");
    }

    /// The spatial reference system is not used, but what PostGIS refuses in its place is refused: an empty object,
    /// and an empty object as the properties of a system that has a type.
    void checkCRS(const char * value)
    {
        if (*value != '{')
            return;

        Member members[] = {Member("type"), Member("properties")};
        pos = value;
        if (!findMembers(members))
            failGeometry("the member 'crs' is an empty object");

        const Member & properties = members[1];
        if (!members[0].isPresent() || !properties.isPresent() || *properties.value != '{')
            return;
        pos = properties.value + 1;
        skipWhitespace();
        if (peek() == '}')
            failGeometry("the member 'properties' of the member 'crs' is an empty object");
    }
};

}


bool parseNumberOfC(std::string_view text, Float64 & value, bool & is_overflow)
{
    /// The readers of GML and of KML read every coordinate here, when they have found where it ends.
    checkInterrupt();
    checkInterruptAfterPass(text.size());
    is_overflow = false;

    bool is_negative = false;
    if (!text.empty() && (text[0] == '-' || text[0] == '+'))
    {
        is_negative = text[0] == '-';
        text.remove_prefix(1);
    }

    if (equalsIgnoreCase(text, "inf") || equalsIgnoreCase(text, "infinity"))
    {
        value = std::numeric_limits<Float64>::infinity();
    }
    else if (text.size() >= 3 && equalsIgnoreCase(text.substr(0, 3), "nan"))
    {
        /// `nan`, or `nan(...)` with letters, digits and underscores in the parentheses.
        text.remove_prefix(3);
        if (!text.empty())
        {
            if (text.size() < 2 || text.front() != '(' || text.back() != ')')
                return false;
            for (const char c : text.substr(1, text.size() - 2))
                if (!isDigit(c) && !(toLowerCase(c) >= 'a' && toLowerCase(c) <= 'z') && c != '_')
                    return false;
        }
        value = std::numeric_limits<Float64>::quiet_NaN();
    }
    else
    {
        const bool is_hexadecimal = text.size() > 2 && text[0] == '0' && (text[1] == 'x' || text[1] == 'X');
        if (is_hexadecimal ? !parseHexadecimalNumber(text.substr(2), value) : !parseDecimalNumber(text, value))
            return false;
        is_overflow = std::isinf(value);
    }

    if (is_negative)
        value = -value;
    return true;
}

void writeGeoJSON(const GeometryView & geometry, String & out, int max_decimal_digits, Int64 options, Int32 srid)
{
    out.clear();

    out += R"({"type":")";
    out += nameOfType(geometry.type);
    out += '"';

    if (srid > 0)
    {
        const bool is_long = (options & GEOJSON_LONG_CRS) != 0;
        const bool is_short = (options & GEOJSON_SHORT_CRS) != 0 || ((options & GEOJSON_SHORT_CRS_UNLESS_4326) != 0 && srid != 4326);
        if (is_long || is_short)
            fmt::format_to(
                std::back_inserter(out),
                R"(,"crs":{{"type":"name","properties":{{"name":"{}{}"}}}})",
                is_long ? "urn:ogc:def:crs:EPSG::" : "EPSG:", srid);
    }

    if ((options & GEOJSON_BBOX) != 0)
    {
        const BoundingBox box = boundingBox(geometry);
        const size_t digits
            = static_cast<size_t>(max_decimal_digits < 0 ? DEFAULT_DIGITS_OF_PRINTF : std::min(max_decimal_digits, MAX_DIGITS));
        out += R"(,"bbox":[)";
        writeFixedNotation(box.min_x, digits, out);
        out += ',';
        writeFixedNotation(box.min_y, digits, out);
        out += ',';
        writeFixedNotation(box.max_x, digits, out);
        out += ',';
        writeFixedNotation(box.max_y, digits, out);
        out += ']';
    }

    out += R"(,"coordinates":)";
    appendCoordinates(geometry, max_decimal_digits, out);
    out += '}';
}

void readGeoJSON(std::string_view text, Geometry & geometry)
{
    geometry.clear(GeometryType::Point);
    GeoJSONReader(text, geometry).read();
}

void asGeoJSON(const GeometryView & geometry, Int32 srid, String & out)
{
    writeGeoJSON(geometry, out, GEOJSON_DEFAULT_DIGITS, GEOJSON_DEFAULT_OPTIONS, srid);
}

void asGeoJSONWithDigits(const GeometryView & geometry, Int32 srid, Int64 max_decimal_digits, String & out)
{
    writeGeoJSON(geometry, out, clampDigits(max_decimal_digits), GEOJSON_DEFAULT_OPTIONS, srid);
}

void asGeoJSONWithOptions(const GeometryView & geometry, Int32 srid, Int64 max_decimal_digits, Int64 options, String & out)
{
    writeGeoJSON(geometry, out, clampDigits(max_decimal_digits), options, srid);
}

void geomFromGeoJSON(std::string_view text, Geometry & result)
{
    readGeoJSON(text, result);
}

}

}
