#include <Common/Geometry/FormatsJSON.h>

#include <Common/Exception.h>
#include <Common/Geometry/Formats.h>
#include <Common/Geometry/Interrupt.h>

#include <fast_float/fast_float.h>
#include <fmt/format.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstring>
#include <iterator>
#include <limits>
#include <optional>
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

/// The box of a collection is the box of its members that are not empty.
BoundingBox boundingBox(const CollectionView & collection)
{
    BoundingBox box;
    for (const GeometryView & member : collection.members)
    {
        /// A collection can be millions of empty members: a member is a step.
        checkInterrupt();
        const BoundingBox member_box = boundingBox(member);
        if (!member_box.is_empty)
            extendBox(box, member_box);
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

/// The member `crs`, if the geometry has a spatial reference identifier and the options ask for it.
void appendCRS(Int32 srid, Int64 options, String & out)
{
    if (srid <= 0)
        return;

    const bool is_long = (options & GEOJSON_LONG_CRS) != 0;
    const bool is_short = (options & GEOJSON_SHORT_CRS) != 0 || ((options & GEOJSON_SHORT_CRS_UNLESS_4326) != 0 && srid != 4326);
    if (is_long || is_short)
        fmt::format_to(
            std::back_inserter(out),
            R"(,"crs":{{"type":"name","properties":{{"name":"{}{}"}}}})",
            is_long ? "urn:ogc:def:crs:EPSG::" : "EPSG:", srid);
}

/// The member `bbox`.
void appendBox(const BoundingBox & box, int max_decimal_digits, String & out)
{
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

/// The value of the digits of an exponent, `text[begin, end)`, which are known to be digits. It is saturated at a power
/// that is beyond every exponent which digits of a mantissa can make up for: a text has fewer than 10^15 characters,
/// so it can cancel the power only by less than that. The zeros in front are skipped in blocks, with a look at
/// the query between them, and then at most sixteen digits are read.
Int64 parseExponentDigits(std::string_view text, size_t begin, size_t end)
{
    constexpr Int64 max_power = 1'000'000'000'000'000;
    text = text.substr(0, end);
    Int64 power = 0;
    for (size_t pos = skipWithInterrupt(text, begin, [](char c) { return c == '0'; }); pos < end && power < max_power; ++pos)
        power = std::min<Int64>(power * 10 + (text[pos] - '0'), max_power);
    return power;
}

/// A number `mantissa * 2^exponent` as a `Float64`, rounded once, to the nearest one with ties to even, also when
/// it is subnormal: converting the mantissa first and applying the exponent then would round it twice.
Float64 roundedBinaryNumber(UInt64 mantissa, Int64 exponent)
{
    if (mantissa == 0)
        return 0;

    /// The powers of two of the bits of a `Float64`: 53 bits, and none below 2^-1074.
    constexpr Int64 mantissa_bits = 53;
    constexpr Int64 min_bit_exponent = -1074;
    /// A power of two that far from zero makes the number the infinity or zero anyway.
    constexpr Int64 max_exponent = 1000000;
    exponent = std::clamp<Int64>(exponent, -max_exponent, max_exponent);

    const Int64 bit_length = 64 - std::countl_zero(mantissa);
    const Int64 kept_bits = std::min(mantissa_bits, exponent + bit_length - min_bit_exponent);
    if (kept_bits >= bit_length)
        return std::ldexp(static_cast<Float64>(mantissa), static_cast<int>(exponent));
    if (kept_bits < 0)
        return 0;
    if (kept_bits == 0)
    {
        /// The number is between 2^-1075 and 2^-1074: the half is the smallest one, which is rounded to zero, the even one.
        const bool is_above_half = (mantissa & ~(UInt64(1) << (bit_length - 1))) != 0;
        return is_above_half ? std::ldexp(1.0, static_cast<int>(min_bit_exponent)) : 0.0;
    }

    const Int64 shift = bit_length - kept_bits;
    UInt64 kept = mantissa >> shift;
    const UInt64 rest = mantissa & ((UInt64(1) << shift) - 1);
    const UInt64 half = UInt64(1) << (shift - 1);
    if (rest > half || (rest == half && (kept & 1)))
        ++kept;
    /// `kept` has at most 54 bits, and then it is a power of two, so it is exact, and so is the result unless it is the infinity.
    return std::ldexp(static_cast<Float64>(kept), static_cast<int>(exponent + shift));
}

/// The digits of a hexadecimal number of C after `0x`, such as `1.8p3`, as a whole. A digit after the point is
/// 1/16 of the one before it, and the number after `p` is a power of two in decimal digits.
bool parseHexadecimalNumber(std::string_view text, Float64 & value)
{
    /// Fifteen digits are 60 bits, more than a `Float64` has. If digits are left behind, the lowest bit says
    /// whether they are zeros, so that the number is rounded the right way when it becomes a `Float64`.
    constexpr size_t max_significant_digits = 15;

    UInt64 mantissa = 0;
    size_t significant_digits = 0;
    bool has_digits = false;
    bool has_point = false;
    bool has_dropped_bits = false;
    Int64 exponent = 0;

    /// The digits can be all of a text of gigabytes: see `scanTokenWithInterrupt`.
    const char * const begin = text.data();
    const char * const end = begin + text.size();
    const char * p = begin;
    scanTokenWithInterrupt(p, end, [&]
    {
        if (*p == '.' && !has_point)
        {
            has_point = true;
            ++p;
            return true;
        }
        const int digit = hexadecimalValue(*p);
        if (digit < 0)
            return false;
        ++p;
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
        return true;
    });
    size_t pos = static_cast<size_t>(p - begin);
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
        const size_t exponent_end = skipWithInterrupt(text, pos, isDigit);
        const Int64 power = parseExponentDigits(text, pos, exponent_end);
        pos = exponent_end;
        exponent += is_negative ? -power : power;
    }
    if (pos != text.size())
        return false;

    if (has_dropped_bits)
        mantissa |= 1;
    value = roundedBinaryNumber(mantissa, exponent);
    return true;
}

/// A decimal number as a whole: `1`, `1.`, `.5`, `1.5e-3`. It is the form that the function `strtod` of C reads.
bool parseDecimalNumber(std::string_view text, Float64 & value)
{
    /// The digits can be all of a text of gigabytes: they are gone through in blocks, with a look at the query between them.
    const auto skip_digits = [&](size_t from) { return skipWithInterrupt(text, from, isDigit); };

    const size_t integer_end = skip_digits(0);
    size_t pos = integer_end;
    size_t fraction_begin = pos;
    size_t fraction_end = pos;
    if (pos < text.size() && text[pos] == '.')
    {
        fraction_begin = pos + 1;
        fraction_end = skip_digits(fraction_begin);
        pos = fraction_end;
    }
    if (integer_end == 0 && fraction_end == fraction_begin)
        return false;

    const size_t exponent_begin = pos;
    if (pos < text.size() && (text[pos] == 'e' || text[pos] == 'E'))
    {
        ++pos;
        if (pos < text.size() && (text[pos] == '-' || text[pos] == '+'))
            ++pos;
        if (pos == text.size() || !isDigit(text[pos]))
            return false;
        pos = skip_digits(pos);
    }
    if (pos != text.size())
        return false;

    /// The syntax is checked above, so only the range can be wrong: then the number is the infinity or zero.
    auto from_chars = [&](std::string_view number)
    {
        const auto res = fast_float::from_chars(number.data(), number.data() + number.size(), value);
        return res.ptr == number.data() + number.size() && (res.ec == std::errc() || res.ec == std::errc::result_out_of_range);
    };

    /// A number of an ordinary length is parsed as it is. A long one would be parsed in one pass of the library
    /// without a look at the query, so it is parsed from its significant digits. A `Float64` is rounded the right way
    /// from the first 767 significant digits of a number and whether there are other digits than zeros after them:
    /// the digits after the first `max_digits` are replaced by one digit 1 if they are not all zeros.
    constexpr size_t max_digits = 800;
    constexpr size_t long_number_size = 4 * max_digits;
    if (text.size() <= long_number_size)
        return from_chars(text);

    const std::string_view integer = text.substr(0, integer_end);
    const std::string_view fraction = text.substr(fraction_begin, fraction_end - fraction_begin);
    const auto is_zero = [](char c) { return c == '0'; };

    /// The digits of the number as one sequence of the integer and the fraction digits, without the zeros in front.
    size_t first = skipWithInterrupt(integer, 0, is_zero);
    const bool starts_in_fraction = first == integer.size();
    if (starts_in_fraction)
        first = integer.size() + skipWithInterrupt(fraction, 0, is_zero);
    const size_t total = integer.size() + fraction.size();
    if (first == total)
    {
        value = 0;
        return true;
    }

    const size_t kept_end = std::min(total, first + max_digits);
    String digits;
    digits.reserve(max_digits + 32);
    for (size_t i = first; i < kept_end; ++i)
        digits += i < integer.size() ? integer[i] : fraction[i - integer.size()];

    /// Whether a digit after the kept ones is not zero.
    bool has_dropped_digits = false;
    if (kept_end < integer.size())
        has_dropped_digits = skipWithInterrupt(integer, kept_end, is_zero) != integer.size();
    if (!has_dropped_digits)
    {
        const size_t fraction_from = std::max(kept_end, integer.size()) - integer.size();
        has_dropped_digits = skipWithInterrupt(fraction, fraction_from, is_zero) != fraction.size();
    }
    if (has_dropped_digits)
        digits += '1';

    /// The power of ten of the last digit that is written and the exponent of the text together, which is clamped then:
    /// a power of ten that far from zero makes the number the infinity or zero anyway.
    constexpr Int64 max_exponent = 1000000;
    Int64 exponent = static_cast<Int64>(total) - static_cast<Int64>(kept_end) - static_cast<Int64>(fraction.size());
    if (has_dropped_digits)
        --exponent;
    if (exponent_begin != text.size())
    {
        size_t i = exponent_begin + 1;
        const bool is_negative = text[i] == '-';
        if (text[i] == '-' || text[i] == '+')
            ++i;
        const Int64 power = parseExponentDigits(text, i, text.size());
        exponent += is_negative ? -power : power;
    }
    digits += 'e';
    digits += std::to_string(std::clamp<Int64>(exponent, -max_exponent, max_exponent));
    return from_chars(digits);
}

/// A coordinate that is written as a string, as PostGIS reads it: it is what the function `strtod` of C reads from
/// a string of C (so the string ends at a zero character), if that is the whole string, and zero otherwise.
/// A number that is too large is zero too.
Float64 coordinateFromString(std::string_view text)
{
    /// The string can be all of a text of gigabytes: it is gone through in blocks, with a look at the query between them.
    text = text.substr(0, findInTextWithInterrupt(text, std::string_view("\0", 1)));
    text.remove_prefix(skipWithInterrupt(text, 0, [](char c) { return isWhitespace(c) || c == '\v' || c == '\f'; }));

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
        {
            data[size] = c;
            ++size;
        }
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
    GeoJSONReader(std::string_view text, GeometryOrCollection & result_)
        : begin(text.data()), pos(text.data()), end(text.data() + text.size()), result(result_)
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
        readGeometry(0);

        /// PostGIS makes the geometry two-dimensional if no position has a third element: see `EmptyCollections`.
        if (result.is_collection && !has_third_coordinate)
            empty_collections.removeFrom(result);
    }

private:
    const char * begin;
    const char * pos;
    const char * end;
    GeometryOrCollection & result;
    /// The geometry that is read now: the result, or a member of the collection.
    Geometry * geometry = nullptr;

    /// The memory for a coordinate that is written as a string.
    String string_buffer;

    /// Whether a position with a third element was read, and the collections whose members are all empty.
    bool has_third_coordinate = false;
    EmptyCollections empty_collections;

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
        scanTokenWithInterrupt(pos, end, [&]
        {
            if (!isWhitespace(*pos))
                return false;
            ++pos;
            return true;
        });
    }

    /// A run of digits, which can be all of the text.
    void skipDigits()
    {
        scanTokenWithInterrupt(pos, end, [&]
        {
            if (!isDigit(*pos))
                return false;
            ++pos;
            return true;
        });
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
        ++pos;
        scanTokenWithInterrupt(pos, end, [&]
        {
            const char c = *pos;
            if (c == '"')
                return false;
            if (static_cast<unsigned char>(c) < 0x20)
                fail("a control character inside of a string");
            ++pos;
            if (c != '\\')
                return true;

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
            return true;
        });
        if (pos == end)
            fail("unexpected end of the text inside of a string");
        ++pos;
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
            skipDigits();

        if (tryChar('.'))
        {
            if (pos == end || !isDigit(*pos))
                fail("expected a digit after the decimal point");
            skipDigits();
        }

        if (tryChar('e') || tryChar('E'))
        {
            if (!tryChar('-'))
                tryChar('+');
            if (pos == end || !isDigit(*pos))
                fail("expected a digit in the exponent");
            skipDigits();
        }
    }


    /// The second step. The text is JSON, `pos` is at the first character of a value when a function is called,
    /// and after the value when it returns.

    /// A string without its content.
    void skipString()
    {
        ++pos;
        scanTokenWithInterrupt(pos, end, [&]
        {
            if (*pos == '"')
                return false;
            if (*pos == '\\' && end - pos > 1)
                ++pos;
            ++pos;
            return true;
        });
        if (pos != end)
            ++pos;
    }

    /// A number, `true`, `false` or `null`.
    void skipScalar()
    {
        scanTokenWithInterrupt(pos, end, [&]
        {
            if (isWhitespace(*pos) || *pos == ',' || *pos == ']' || *pos == '}')
                return false;
            ++pos;
            return true;
        });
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

        /// A member that is not of a geometry can be all of the text, and a single number in it can be gigabytes:
        /// the characters between the strings are gone through in blocks, with a look at the query after each block.
        size_t depth = 0;
        bool closed = false;
        while (pos != end && !closed)
        {
            if (*pos == '"')
            {
                skipString();
                continue;
            }
            scanTokenWithInterrupt(pos, end, [&]
            {
                const char c = *pos;
                if (c == '"')
                    return false;
                ++pos;
                if (c == '[' || c == '{')
                {
                    ++depth;
                }
                else if (c == ']' || c == '}')
                {
                    if (depth <= 1)
                    {
                        closed = true;
                        return false;
                    }
                    --depth;
                }
                return true;
            });
        }
    }

    /// Passes the characters of the string at `pos` to `sink`, with the escape sequences replaced by what they mean,
    /// in UTF-8. A half of a surrogate pair without the other half is U+FFFD, as in PostGIS.
    template <typename Sink>
    void decodeString(Sink && sink)
    {
        ++pos;
        scanTokenWithInterrupt(pos, end, [&]
        {
            const char c = *pos;
            if (c == '"')
                return false;
            ++pos;
            if (c != '\\' || pos == end)
            {
                sink(c);
                return true;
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
            return true;
        });
        if (pos != end)
            ++pos;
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
        has_third_coordinate = has_third_coordinate || count > 2;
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
                geometry->add(point);
        }
        return has_elements;
    }

    /// The rings of a polygon. A ring without positions is skipped. If it is the first ring, the polygon is empty,
    /// as in PostGIS, which also does not look at the other rings if the first one is an empty array, and checks
    /// them if it is an array of empty positions.
    void readRings()
    {
        const size_t points_before = geometry->points.size();
        const size_t parts_before = geometry->part_ends.size();

        bool is_first = true;
        bool is_empty = false;
        for (bool has_element = enterArray(); has_element; has_element = nextElement())
        {
            if (peek() != '[')
                failGeometry("a ring of a polygon is not an array");

            const size_t ring_begin = geometry->points.size();
            const bool has_elements = readPositions();
            if (geometry->points.size() != ring_begin)
            {
                geometry->endPart();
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
            geometry->points.resize(points_before);
            geometry->part_ends.resize(parts_before);
        }
    }

    /// The object of a geometry: of the text if `depth` is zero, or of a member of a collection that is inside
    /// of `depth` collections. The members of a collection inside a collection are added in its place.
    /// The functions call each other not deeper than the limit of the nesting of the text lets them: a collection
    /// inside a collection is two levels of it, an object in an array.
    /// Returns whether the geometry is empty, which a collection is if all its members are.
    bool readGeometry(size_t depth)
    {
        static_assert(GEOJSON_MAX_DEPTH <= 2 * MAX_GEOMETRY_COLLECTION_NESTING_DEPTH);

        if (peek() != '{')
            failGeometry(depth == 0 ? "the text is not an object" : "a member of a geometry collection is not an object");

        Member members[] = {Member("type"), Member("coordinates"), Member("crs"), Member("geometries")};
        const Member & type = members[0];
        const Member & coordinates = members[1];
        const Member & crs = members[2];
        const Member & geometries = members[3];
        findMembers(members);
        /// `findMembers` stops at the bracket that closes the object.
        const char * const object_end = pos == end ? pos : pos + 1;

        if (!type.isPresent())
            failGeometry("the object has no member 'type'");
        const std::optional<GeometryType> geometry_type = readType(type.value);

        /// As in PostGIS, the spatial reference system of a member of a collection is not looked at.
        if (depth == 0 && crs.isPresent())
            checkCRS(crs.value);

        if (!geometry_type)
        {
            if (depth == 0)
                result.startCollection();
            const size_t members_begin = result.size;
            const bool is_empty = readMembers(geometries, depth + 1);
            if (is_empty)
                empty_collections.add(members_begin, result.size);
            pos = object_end;
            return is_empty;
        }

        geometry = depth == 0 ? &result.startGeometry() : &result.addMember(*geometry_type);
        geometry->clear(*geometry_type);

        if (!coordinates.isPresent())
            failGeometry("the object has no member 'coordinates'");
        pos = coordinates.value;
        if (peek() != '[')
            failGeometry("the member 'coordinates' is not an array");

        switch (geometry->type)
        {
            case GeometryType::Point:
            {
                Point point;
                if (readPosition(point))
                    geometry->add(point);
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
                    geometry->endPart();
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
                    geometry->endPolygon();
                }
                break;

            case GeometryType::Ring:
            case GeometryType::Box:
                break;
        }

        /// A geometry of empty members only is a geometry without members.
        const bool is_empty = geometry->points.empty();
        if (is_empty)
            geometry->clear();
        pos = object_end;
        return is_empty;
    }

    /// The members of a collection: the objects of the array `geometries`, each of which is a geometry.
    /// Returns whether all of them are empty.
    bool readMembers(const Member & geometries, size_t depth)
    {
        if (!geometries.isPresent())
            failGeometry("the object of a geometry collection has no member 'geometries'");
        pos = geometries.value;
        /// PostGIS takes what is not an array as an array without elements. It is an error here,
        /// as the member `coordinates` that is not an array is.
        if (peek() != '[')
            failGeometry("the member 'geometries' is not an array");

        bool is_empty = true;
        for (bool has_element = enterArray(); has_element; has_element = nextElement())
            is_empty = readGeometry(depth) && is_empty;
        return is_empty;
    }

    /// The type of a geometry, or nothing if it is a collection.
    std::optional<GeometryType> readType(const char * value)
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
                return std::nullopt;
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


void EmptyCollections::add(size_t begin, size_t end)
{
    if (begin == end)
        return;

    /// The collections inside of this one were told before it, and their members are among its members.
    while (!ranges.empty() && ranges.back().first >= begin)
    {
        checkInterrupt();
        ranges.pop_back();
    }
    growIfFullWithInterrupt(ranges);
    ranges.emplace_back(begin, end);
}

void EmptyCollections::removeFrom(GeometryOrCollection & result) const
{
    if (ranges.empty())
        return;

    /// The members after a range, up to the next one, take the places of the members that are removed:
    /// the geometries change places, so that the removed ones are the last ones, with their memory.
    const std::span<Geometry> members = result.collection();
    size_t kept = ranges.front().first;
    for (size_t range = 0; range < ranges.size(); ++range)
    {
        checkInterrupt();
        const size_t from = ranges[range].second;
        const size_t to = range + 1 < ranges.size() ? ranges[range + 1].first : members.size();
        for (size_t i = from; i < to; ++i)
        {
            checkInterrupt();
            std::swap(members[kept], members[i]);
            ++kept;
        }
    }

    const size_t removed = members.size() - kept;
    for (size_t i = 0; i < removed; ++i)
        result.removeLastMember();
    checkInterruptAfterPass(removed);
}

bool parseNumberOfC(std::string_view text, Float64 & value, bool & is_overflow)
{
    /// The readers of GML and of KML read every coordinate here, when they have found where it ends. The characters
    /// of a long number are counted by the loops below, which go through them in blocks.
    checkInterrupt();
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
            const std::string_view payload = text.substr(1, text.size() - 2);
            const auto is_payload_character
                = [](char c) { return isDigit(c) || (toLowerCase(c) >= 'a' && toLowerCase(c) <= 'z') || c == '_'; };
            if (skipWithInterrupt(payload, 0, is_payload_character) != payload.size())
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

    appendCRS(srid, options, out);
    if ((options & GEOJSON_BBOX) != 0)
        appendBox(boundingBox(geometry), max_decimal_digits, out);

    out += R"(,"coordinates":)";
    appendCoordinates(geometry, max_decimal_digits, out);
    out += '}';
}

void writeCollectionGeoJSON(const CollectionView & collection, String & out, int max_decimal_digits, Int64 options, Int32 srid)
{
    if (!collection.is_collection)
    {
        writeGeoJSON(collection.members.front(), out, max_decimal_digits, options, srid);
        return;
    }

    out.clear();
    out += R"({"type":"GeometryCollection")";

    appendCRS(srid, options, out);
    /// As in PostGIS, a collection without members has no box, and a collection of empty members has the box of zeros.
    if ((options & GEOJSON_BBOX) != 0 && !collection.members.empty())
        appendBox(boundingBox(collection), max_decimal_digits, out);

    out += R"(,"geometries":[)";
    /// As in PostGIS, a collection of empty members only is written without them.
    if (!collection.empty())
    {
        for (size_t i = 0; i < collection.members.size(); ++i)
        {
            /// A member can be an empty one, which writes no coordinate: the members are counted here.
            checkInterrupt();
            const GeometryView & member = collection.members[i];
            if (i != 0)
                out += ',';
            out += R"({"type":")";
            out += nameOfType(member.type);
            out += R"(","coordinates":)";
            appendCoordinates(member, max_decimal_digits, out);
            out += '}';
        }
    }
    out += "]}";
}

void readGeoJSON(std::string_view text, GeometryOrCollection & result)
{
    result.startGeometry().clear(GeometryType::Point);
    GeoJSONReader(text, result).read();
}

void readGeoJSON(std::string_view text, Geometry & geometry)
{
    GeometryOrCollection result;
    std::swap(result.geometry, geometry);
    readGeoJSON(text, result);
    if (result.is_collection)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Geometries of the type GeometryCollection are not supported");
    std::swap(result.geometry, geometry);
}

void asGeoJSON(const CollectionView & geometry, Int32 srid, String & out)
{
    writeCollectionGeoJSON(geometry, out, GEOJSON_DEFAULT_DIGITS, GEOJSON_DEFAULT_OPTIONS, srid);
}

void asGeoJSONWithDigits(const CollectionView & geometry, Int32 srid, Int64 max_decimal_digits, String & out)
{
    writeCollectionGeoJSON(geometry, out, clampDigits(max_decimal_digits), GEOJSON_DEFAULT_OPTIONS, srid);
}

void asGeoJSONWithOptions(const CollectionView & geometry, Int32 srid, Int64 max_decimal_digits, Int64 options, String & out)
{
    writeCollectionGeoJSON(geometry, out, clampDigits(max_decimal_digits), options, srid);
}

void geomFromGeoJSON(std::string_view text, GeometryOrCollection & result)
{
    readGeoJSON(text, result);
}

}

}
