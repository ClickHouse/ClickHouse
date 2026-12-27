#include <Common/Geometry/Buffer.h>

#include <Common/Exception.h>
#include <Common/Geometry/BufferImpl.h>
#include <Common/Geometry/BufferSort.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/MessageExcerpt.h>
#include <Common/Geometry/NodingIntersection.h>
#include <Common/Geometry/TopologyScaling.h>

#include <fast_float/fast_float.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <numbers>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

}

namespace DB::Geo
{

using BufferDetail::side_left;
using BufferDetail::side_right;

/// A curve that has the buffer on its right in its direction, and one that has it on its left. In the numbers
/// of `polygonsByWinding` a curve of the first kind counts as reversed: then the buffer is where the curves wind
/// a positive number of times.
using BufferDetail::tag_buffer_on_left;
using BufferDetail::tag_buffer_on_right;

namespace
{

/// A ring of less points than this is not checked for an inverted curve, and of this number or more is not either.
constexpr size_t min_inverted_ring_size = 4;
constexpr size_t max_inverted_ring_size = 9;
constexpr size_t inverted_curve_vertex_factor = 4;

/// The buffer with a reduced precision starts with this number of decimal digits.
constexpr int max_precision_digits = 12;
constexpr Float64 nearness_factor = 0.99;

/// The signed area of a ring is negative: the ring is counterclockwise (`Orientation.isCCWArea` of JTS).
bool isCounterClockwiseByArea(PointsView ring)
{
    if (ring.size() < 3)
        return false;
    /// The terms are added in the order of the points.
    Float64 sum = 0.0;
    const Float64 x0 = ring[0].x;
    forEachIndexWithInterrupt(1, ring.size() - 1, [&](size_t i)
    {
        const Float64 x = ring[i].x - x0;
        const Float64 y1 = ring[i + 1].y;
        const Float64 y2 = ring[i - 1].y;
        sum += x * (y2 - y1);
    });
    return sum / 2.0 < 0;
}

Float64 ringArea(PointsView ring)
{
    if (ring.size() < 3)
        return 0.0;
    Float64 sum = 0.0;
    const Float64 x0 = ring[0].x;
    forEachIndexWithInterrupt(1, ring.size() - 1, [&](size_t i) { sum += (ring[i].x - x0) * (ring[i - 1].y - ring[i + 1].y); });
    return std::abs(sum / 2.0);
}

Float64 pointToLineDistance(const Point & p, PointsView line)
{
    Float64 min_distance = NodingDetail::pointDistance(p, line[0]);
    for (size_t i = 0; i + 1 < line.size(); ++i)
        min_distance = std::min(min_distance, NodingDetail::pointToSegmentDistance(p, line[i], line[i + 1]));
    return min_distance;
}

/// A triangle disappears if the distance is greater than the radius of its inscribed circle.
bool isTriangleErodedCompletely(PointsView triangle, Float64 distance)
{
    const Point & a = triangle[0];
    const Point & b = triangle[1];
    const Point & c = triangle[2];
    const Float64 length_ab = NodingDetail::pointDistance(a, b);
    const Float64 length_bc = NodingDetail::pointDistance(b, c);
    const Float64 length_ca = NodingDetail::pointDistance(c, a);
    const Float64 circumference = length_bc + length_ca + length_ab;
    const Point in_centre(
        (length_bc * a.x + length_ca * b.x + length_ab * c.x) / circumference,
        (length_bc * a.y + length_ca * b.y + length_ab * c.y) / circumference);
    const Float64 distance_to_centre = NodingDetail::pointToSegmentDistance(in_centre, a, b);
    return distance_to_centre < std::abs(distance);
}

/// The side of a ring that is offset inwards disappears: the curve would be an artifact (`isRingFullyEroded` of JTS).
/// The ring is closed.
bool isRingFullyEroded(PointsView ring, bool is_hole, Float64 distance)
{
    if (ring.size() < 4)
        return true;
    if (ring.size() == 4)
        return isTriangleErodedCompletely(ring, distance);

    const bool is_erodable = (is_hole && distance > 0) || (!is_hole && distance < 0);
    if (!is_erodable)
        return false;

    Float64 min_x = ring[0].x;
    Float64 max_x = ring[0].x;
    Float64 min_y = ring[0].y;
    Float64 max_y = ring[0].y;
    forEachWithInterrupt(ring, [&](const Point & point)
    {
        min_x = std::min(min_x, point.x);
        max_x = std::max(max_x, point.x);
        min_y = std::min(min_y, point.y);
        max_y = std::max(max_y, point.y);
    });
    const Float64 min_dimension = std::min(max_y - min_y, max_x - min_x);
    return 2 * std::abs(distance) > min_dimension;
}

/// The curve of a small ring went inside out: nothing of it is at the distance from the ring (`isRingCurveInverted` of JTS).
bool isRingCurveInverted(PointsView ring, Float64 distance, PointsView curve)
{
    if (distance == 0.0)
        return false;
    if (ring.size() < min_inverted_ring_size || ring.size() >= max_inverted_ring_size)
        return false;
    if (curve.size() > inverted_curve_vertex_factor * ring.size())
        return false;

    const Float64 tolerance = nearness_factor * std::abs(distance);
    for (size_t i = 0; i + 1 < curve.size(); ++i)
    {
        const Point & vertex = curve[i];
        if (pointToLineDistance(vertex, ring) > tolerance)
            return false;
        const Point & next = curve[i + 1];
        const Point middle((vertex.x + next.x) / 2, (vertex.y + next.y) / 2);
        if (pointToLineDistance(middle, ring) > tolerance)
            return false;
    }
    return true;
}

/// The curve is a convex polygon that goes clockwise (the points on a side of it are allowed). Then nothing of it
/// crosses, and the area it winds around once is the polygon itself.
/// The curve is closed and has no repeated points.
bool isConvexClockwise(PointsView curve)
{
    if (curve.size() < 4)
        return false;
    const size_t count = curve.size() - 1;

    int previous_x_sign = 0;
    int first_x_sign = 0;
    size_t x_sign_changes = 0;
    for (size_t i = 0; i < count; ++i)
    {
        checkInterruptAtStep(i);
        const Point & a = curve[i];
        const Point & b = curve[i + 1];
        const Point & c = curve[i + 2 <= count ? i + 2 : 1];

        const int side = NodingDetail::orientation(a, b, c);
        if (side > 0)
            return false;
        if (side == 0)
        {
            /// Straight on, not back. The products have the same sign, so the sum is not rounded to another one.
            const Float64 dot = (b.x - a.x) * (c.x - b.x) + (b.y - a.y) * (c.y - b.y);
            if (!(dot > 0))
                return false;
        }

        /// The direction turns to the right all the time; it makes one turn if it changes between
        /// "to the right" and "to the left" twice.
        const int x_sign = (b.x > a.x) - (b.x < a.x);
        if (x_sign != 0)
        {
            if (previous_x_sign == 0)
                first_x_sign = x_sign;
            else if (x_sign != previous_x_sign)
                ++x_sign_changes;
            previous_x_sign = x_sign;
        }
    }
    if (previous_x_sign == 0)
        return false;
    if (previous_x_sign != first_x_sign)
        ++x_sign_changes;
    return x_sign_changes == 2;
}

Box boxOf(PointsView points)
{
    Box box(points[0], points[0]);
    forEachWithInterrupt(points, [&](const Point & point)
    {
        box.min_corner.x = std::min(box.min_corner.x, point.x);
        box.min_corner.y = std::min(box.min_corner.y, point.y);
        box.max_corner.x = std::max(box.max_corner.x, point.x);
        box.max_corner.y = std::max(box.max_corner.y, point.y);
    });
    return box;
}

/// Whether the points are one point for the buffer: the distance between them is zero. These are equal points, and also
/// points so close that the square of the distance is rounded to zero (closer than 1e-162 or so, which only numbers
/// next to zero can be). The offset of a segment divides by its length, so such a segment cannot be left in the input,
/// and PostGIS tells the points of the input apart in this way too.
bool isSamePoint(const Point & a, const Point & b)
{
    const Float64 dx = a.x - b.x;
    const Float64 dy = a.y - b.y;
    return dx * dx + dy * dy == 0.0;
}

bool isSpace(char c)
{
    return c == ' ' || c == '\t' || c == '\n' || c == '\v' || c == '\f' || c == '\r';
}

/// The integer at the start of the text, as `atoi` reads it; a number out of the range is the end of the range.
Int64 parseIntegerPrefix(std::string_view text)
{
    size_t pos = 0;
    while (pos < text.size() && isSpace(text[pos]))
        ++pos;
    bool is_negative = false;
    if (pos < text.size() && (text[pos] == '+' || text[pos] == '-'))
    {
        is_negative = text[pos] == '-';
        ++pos;
    }
    Int64 value = 0;
    constexpr Int64 limit = std::numeric_limits<Int32>::max();
    for (; pos < text.size() && text[pos] >= '0' && text[pos] <= '9'; ++pos)
    {
        checkInterruptAtStep(pos);
        value = std::min<Int64>(value * 10 + (text[pos] - '0'), limit);
    }
    return is_negative ? -value : value;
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

/// The number at the start of the text, as `atof` reads it: zero if there is none.
Float64 parseFloatPrefix(std::string_view text)
{
    size_t pos = 0;
    while (pos < text.size() && isSpace(text[pos]))
        ++pos;
    bool is_negative = false;
    if (pos < text.size() && (text[pos] == '+' || text[pos] == '-'))
    {
        is_negative = text[pos] == '-';
        ++pos;
    }

    Float64 value = 0;
    if (pos + 1 < text.size() && text[pos] == '0' && (text[pos + 1] == 'x' || text[pos + 1] == 'X'))
    {
        /// A hexadecimal number with an optional binary exponent. Without digits after the prefix it is the zero before it.
        size_t digits_pos = pos + 2;
        int exponent = 0;
        bool has_digits = false;
        bool after_point = false;
        for (; digits_pos < text.size(); ++digits_pos)
        {
            checkInterruptAtStep(digits_pos);
            if (text[digits_pos] == '.' && !after_point)
            {
                after_point = true;
                continue;
            }
            const int digit = hexDigit(text[digits_pos]);
            if (digit < 0)
                break;
            has_digits = true;
            if (value < 0x1p1000)
            {
                value = value * 16 + digit;
                if (after_point)
                    exponent -= 4;
            }
            else if (!after_point)
                exponent += 4;
        }
        if (has_digits)
        {
            if (digits_pos + 1 < text.size() && (text[digits_pos] == 'p' || text[digits_pos] == 'P'))
            {
                size_t exponent_pos = digits_pos + 1;
                bool is_exponent_negative = false;
                if (text[exponent_pos] == '+' || text[exponent_pos] == '-')
                {
                    is_exponent_negative = text[exponent_pos] == '-';
                    ++exponent_pos;
                }
                int binary_exponent = 0;
                for (; exponent_pos < text.size() && text[exponent_pos] >= '0' && text[exponent_pos] <= '9'; ++exponent_pos)
                    binary_exponent = std::min(binary_exponent * 10 + (text[exponent_pos] - '0'), 100000);
                exponent += is_exponent_negative ? -binary_exponent : binary_exponent;
            }
            value = std::ldexp(value, exponent);
        }
    }
    else if (pos < text.size())
    {
        const auto res = fast_float::from_chars(text.data() + pos, text.data() + text.size(), value);
        if (res.ec == std::errc::invalid_argument)
            value = 0;
    }
    return is_negative ? -value : value;
}

/// The value of a numeric parameter, which is limited in length. A number is read in one pass without a look at the query
/// (`fast_float::from_chars` cannot be interrupted), so a value of any length would keep the query running for as long
/// as it takes to read it. No meaningful number needs so many characters.
std::string_view numericParameterValue(std::string_view key, std::string_view value)
{
    constexpr size_t max_numeric_value_length = 1000;
    if (value.size() > max_numeric_value_length)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Too long value of buffer parameter '{}': {} characters, the maximum is {}",
            excerptForMessage(key), value.size(), max_numeric_value_length);
    return value;
}

enum class ParameterSet : UInt8
{
    Buffer,
    OffsetCurve,
};

void parseParameters(std::string_view text, ParameterSet set, BufferParameters & parameters)
{
    /// The text is not limited in length, and a parameter can be given many times: the characters are the steps
    /// of the parse, so that a long text does not keep the query running after it has to stop.
    size_t pos = 0;
    while (pos < text.size())
    {
        /// The words are separated by spaces, and by nothing else.
        if (text[pos] == ' ')
        {
            checkInterruptAtStep(pos);
            ++pos;
            continue;
        }
        /// A word can be long as well: it is searched for its end and for its '=' in blocks, with a look at the query
        /// between them, and not by `find`, which would go through all of it at once.
        const size_t end = findIndexWithInterrupt(pos, text.size(), [&](size_t i) { return text[i] == ' '; });
        const std::string_view word = text.substr(pos, end - pos);
        checkInterrupt(word.size());
        pos = end;

        const size_t equals = findIndexWithInterrupt(0, word.size(), [&](size_t i) { return word[i] == '='; });
        if (equals == word.size() || equals + 1 == word.size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing value for buffer parameter '{}'", excerptForMessage(word));
        const std::string_view key = word.substr(0, equals);
        const std::string_view value = word.substr(equals + 1);

        if (key == "endcap" && set == ParameterSet::Buffer)
        {
            if (value == "round")
                parameters.end_cap = BufferEndCap::Round;
            else if (value == "flat" || value == "butt")
                parameters.end_cap = BufferEndCap::Flat;
            else if (value == "square")
                parameters.end_cap = BufferEndCap::Square;
            else
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS, "Invalid buffer end cap style: '{}' (accept: 'round', 'flat', 'butt' or 'square')",
                    excerptForMessage(value));
        }
        else if (key == "join")
        {
            if (value == "round")
                parameters.join = BufferJoin::Round;
            else if (value == "mitre" || value == "miter")
                parameters.join = BufferJoin::Mitre;
            else if (value == "bevel")
                parameters.join = BufferJoin::Bevel;
            else
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS, "Invalid buffer join style: '{}' (accept: 'round', 'mitre', 'miter' or 'bevel')",
                    excerptForMessage(value));
        }
        else if (key == "mitre_limit" || key == "miter_limit")
        {
            parameters.mitre_limit = parseFloatPrefix(numericParameterValue(key, value));
            if (std::isnan(parameters.mitre_limit))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The mitre limit of a buffer cannot be NaN");
        }
        else if (key == "quad_segs")
            parameters.quad_segs = parseIntegerPrefix(numericParameterValue(key, value));
        else if (key == "side" && set == ParameterSet::Buffer)
        {
            if (value == "both")
                parameters.is_single_sided = false;
            else if (value == "left")
                parameters.is_single_sided = true;
            else if (value == "right")
            {
                parameters.is_single_sided = true;
                parameters.negate_distance = !parameters.negate_distance;
            }
            else
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS, "Invalid side parameter: '{}' (accept: 'right', 'left', 'both')", excerptForMessage(value));
        }
        else if (set == ParameterSet::Buffer)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Invalid buffer parameter: '{}' (accept: 'endcap', 'join', 'mitre_limit', 'miter_limit', 'quad_segs' and 'side')",
                excerptForMessage(key));
        else
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Invalid buffer parameter: '{}' (accept: 'join', 'mitre_limit', 'miter_limit' and 'quad_segs')",
                excerptForMessage(key));
    }
}

}

namespace BufferDetail
{

size_t elementCount(const GeometryView & geometry)
{
    switch (geometry.type)
    {
        case GeometryType::Point:
        case GeometryType::LineString:
        case GeometryType::Ring:
        case GeometryType::Polygon:
        case GeometryType::Box:
            return 1;
        case GeometryType::MultiPoint:
            return pointCount(geometry);
        case GeometryType::MultiLineString:
            return geometry.parts.size();
        case GeometryType::MultiPolygon:
            return polygonCount(geometry);
    }
    return 1;
}

Float64 checkedMagnitude(const GeometryView & geometry)
{
    Float64 magnitude = 0;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        for (size_t i = 0; i < part.size; ++i)
        {
            checkInterruptAtStep(i);
            const Float64 x = std::abs(part.data[i].x);
            const Float64 y = std::abs(part.data[i].y);
            /// Every coordinate is compared on its own, and so that a NaN fails: the larger of a number and a NaN
            /// can be the number.
            if (!(x <= std::numeric_limits<Float64>::max()) || !(y <= std::numeric_limits<Float64>::max()))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Geometry has a coordinate that is not finite");
            magnitude = std::max({magnitude, x, y});
        }
    }
    return magnitude;
}

Float64 polygonArea(const Geometry & geometry, size_t polygon)
{
    Float64 area = 0;
    for (size_t ring = geometry.polygonBegin(polygon); ring < geometry.polygonEnd(polygon); ++ring)
    {
        checkInterrupt();
        const Float64 ring_area = ringArea(geometry.part(ring));
        area += ring == geometry.polygonBegin(polygon) ? ring_area : -ring_area;
    }
    return area;
}

void keepLargestPolygon(Geometry & result, Vector<Point> & buffer)
{
    if (result.type != GeometryType::MultiPolygon || result.polygonCount() < 2)
        return;

    size_t largest = 0;
    Float64 largest_area = 0;
    for (size_t polygon = 0; polygon < result.polygonCount(); ++polygon)
    {
        checkInterrupt();
        const Float64 area = polygonArea(result, polygon);
        if (polygon == 0 || area > largest_area)
        {
            largest = polygon;
            largest_area = area;
        }
    }

    const size_t ring_begin = result.polygonBegin(largest);
    const size_t ring_end = result.polygonEnd(largest);
    const size_t point_begin = result.partBegin(ring_begin);
    const size_t point_end = result.partEnd(ring_end - 1);
    buffer.clear();
    buffer.reserve(point_end - point_begin);
    appendWithInterrupt(buffer, result.points.data() + point_begin, result.points.data() + point_end);
    /// The query is not looked at while the geometry is changed in its place.
    for (size_t ring = ring_begin; ring < ring_end; ++ring)
        result.part_ends[ring - ring_begin] = result.part_ends[ring] - point_begin;
    result.part_ends.resize(ring_end - ring_begin);
    result.polygon_ends.clear();
    result.points.swap(buffer);
    result.type = GeometryType::Polygon;
    checkInterruptAfterPass(ring_end - ring_begin);
}

}

void parseBufferParameters(std::string_view text, BufferParameters & parameters)
{
    parseParameters(text, ParameterSet::Buffer, parameters);
}

void parseOffsetCurveParameters(std::string_view text, BufferParameters & parameters)
{
    parseParameters(text, ParameterSet::OffsetCurve, parameters);
}

PointsView BufferEngine::Impl::closeRing(PointsView ring)
{
    if (ring.empty() || ring.front() == ring.back())
        return ring;
    closed_ring.clear();
    closed_ring.reserve(ring.size() + 1);
    appendWithInterrupt(closed_ring, ring.data(), ring.data() + ring.size());
    closed_ring.push_back(ring.front());
    return PointsView(closed_ring.data(), closed_ring.size());
}

PointsView BufferEngine::Impl::clean(PointsView points)
{
    bool has_repeated = false;
    for (size_t i = 1; i < points.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (isSamePoint(points[i], points[i - 1]))
        {
            has_repeated = true;
            break;
        }
    }
    if (!has_repeated)
        return points;

    /// A point is compared with the previous point that is left, not with the previous point of the input.
    clean_points.clear();
    clean_points.reserve(points.size());
    for (size_t i = 0; i < points.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (clean_points.empty() || !isSamePoint(clean_points.back(), points[i]))
            clean_points.push_back(points[i]);
    }
    return PointsView(clean_points.data(), clean_points.size());
}

void BufferEngine::Impl::finishCurve(size_t start, UInt32 tag)
{
    /// A negative zero becomes a positive one, and equal points that follow each other (there are none unless
    /// the distance is too little to tell points apart) become one, as the noding expects.
    Vector<Point> & points = curves.points;
    size_t end = start;
    for (size_t i = start; i < points.size(); ++i)
    {
        /// The curve of a line of millions of points.
        checkInterruptAtStep(i - start);
        const Point point(points[i].x + 0.0, points[i].y + 0.0);
        if (end == start || !(points[end - 1] == point))
        {
            points[end] = point;
            ++end;
        }
    }
    points.resize(end);
    curves.finish(start, tag);
}

void BufferEngine::Impl::addPoint(const Point & point)
{
    if (distance <= 0.0)
        return;
    const size_t start = curves.points.size();
    curve_builder.lineCurve(PointsView(&point, 1), distance, curves.points);
    finishCurve(start, tag_buffer_on_right);
}

void BufferEngine::Impl::addLineString(PointsView line)
{
    if (curve_builder.isLineOffsetEmpty(distance))
        return;
    const PointsView points = clean(line);
    if (points.empty())
        return;

    const bool is_ring = points.size() >= 4 && points.front() == points.back();
    if (is_ring && !curve_builder.getParameters().is_single_sided)
    {
        addLinearRingSides(points);
        return;
    }
    const size_t start = curves.points.size();
    curve_builder.lineCurve(points, distance, curves.points);
    finishCurve(start, tag_buffer_on_right);
}

void BufferEngine::Impl::addLinearRingSides(PointsView ring)
{
    /// The curve of the side that is the inside of the ring is not made if the inside disappears: it would be an artifact.
    const bool is_hole_computed = !isRingFullyEroded(ring, true, distance);
    const bool is_counterclockwise = isCounterClockwiseByArea(ring);

    if (!is_counterclockwise || is_hole_computed)
        addRingSide(ring, distance, side_left, tag_buffer_on_right);
    if (is_counterclockwise || is_hole_computed)
        addRingSide(ring, distance, side_right, tag_buffer_on_left);
}

void BufferEngine::Impl::addPolygon(const Part * rings, size_t ring_count)
{
    Float64 offset_distance = distance;
    int offset_side = side_left;
    if (distance < 0.0)
    {
        offset_distance = -distance;
        offset_side = side_right;
    }

    {
        const PointsView raw_shell = closeRing(rings[0].points());
        if (raw_shell.empty())
            return;
        if (distance < 0.0 && isRingFullyEroded(raw_shell, false, distance))
            return;
        const PointsView shell = clean(raw_shell);
        if (distance <= 0.0 && shell.size() < 3)
            return;
        addPolygonRingSide(shell, offset_distance, offset_side, tag_buffer_on_right);
    }

    for (size_t i = 1; i < ring_count; ++i)
    {
        checkInterrupt();
        const PointsView raw_hole = closeRing(rings[i].points());
        if (raw_hole.empty())
            continue;
        /// A hole that disappears is not made at all.
        if (distance > 0.0 && isRingFullyEroded(raw_hole, true, distance))
            continue;
        const PointsView hole = clean(raw_hole);
        /// The curve of a hole is on the other side, and the buffer is on the other side of it.
        addPolygonRingSide(hole, offset_distance, -offset_side, tag_buffer_on_left);
    }
}

void BufferEngine::Impl::addPolygonRingSide(PointsView ring, Float64 offset_distance, int side, UInt32 clockwise_tag)
{
    if (offset_distance == 0.0 && ring.size() < 4)
        return;
    /// The side and the tag are for a clockwise ring; a counterclockwise one has everything the other way.
    UInt32 tag = clockwise_tag;
    if (ring.size() >= 4 && isCounterClockwiseByArea(ring))
    {
        tag ^= 1;
        side = -side;
    }
    addRingSide(ring, offset_distance, side, tag);
}

void BufferEngine::Impl::addRingSide(PointsView ring, Float64 offset_distance, int side, UInt32 tag)
{
    const size_t start = curves.points.size();
    curve_builder.ringCurve(ring, side, offset_distance, curves.points);
    const PointsView curve(curves.points.data() + start, curves.points.size() - start);
    if (isRingCurveInverted(ring, offset_distance, curve))
    {
        curves.points.resize(start);
        return;
    }
    finishCurve(start, tag);
}

void BufferEngine::Impl::addCurves(const GeometryView & geometry)
{
    switch (geometry.dimension)
    {
        case Dimension::Pointlike:
        {
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                for (size_t i = 0; i < part.size; ++i)
                {
                    /// The curve of a point is a circle of many points.
                    checkInterrupt(64);
                    addPoint(part.data[i]);
                }
            }
            break;
        }
        case Dimension::Linear:
        {
            for (const Part & part : geometry.parts)
            {
                checkInterrupt(1 + part.size);
                addLineString(part.points());
            }
            break;
        }
        case Dimension::Areal:
        {
            const size_t count = geometry.parts.size();
            for (size_t begin = 0; begin < count;)
            {
                size_t end = begin + 1;
                while (end < count && !geometry.parts[end].starts_polygon)
                    ++end;
                for (size_t ring = begin; ring < end; ++ring)
                    checkInterrupt(1 + geometry.parts[ring].size);
                addPolygon(geometry.parts.data() + begin, end - begin);
                begin = end;
            }
            break;
        }
    }
}

bool BufferEngine::Impl::tryConvexCurves(Geometry & result)
{
    const size_t count = curves.size();
    for (size_t i = 0; i < count; ++i)
    {
        /// The circles of a million points.
        checkInterrupt(curves.string(i).size());
        if (curves.tags[i] != tag_buffer_on_right || !isConvexClockwise(curves.string(i)))
            return false;
    }

    if (count == 1)
    {
        result.clear(GeometryType::Polygon);
        result.addPart(curves.string(0));
        return true;
    }

    /// Convex curves whose boxes have no common points are the polygons of the result.
    boxes.resize(count);
    for (size_t i = 0; i < count; ++i)
    {
        checkInterrupt(curves.string(i).size());
        boxes[i] = boxOf(curves.string(i));
    }
    box_tree.build(boxes);
    if (box_tree.selfJoin([](UInt32, UInt32) { return true; }))
        return false;

    /// In the order of the general way: the curves by their first points, which are the nodes of the graph,
    /// and then sorted by their rightmost points the way the parts of the graph are.
    order.resize(count);
    forEachIndexWithInterrupt(0, count, [&](size_t i) { order[i] = static_cast<UInt32>(i); });
    /// No two elements are equivalent.
    interruptibleSort(order.begin(), order.end(), [&](UInt32 a, UInt32 b)
    {
        const Point & start_a = curves.points[curves.begin(a)];
        const Point & start_b = curves.points[curves.begin(b)];
        if (start_a.x != start_b.x)
            return start_a.x < start_b.x;
        if (start_a.y != start_b.y)
            return start_a.y < start_b.y;
        return a < b;
    });
    BufferDetail::sortLikeLibstdcxx(order.data(), order.data() + count, [&](UInt32 a, UInt32 b)
    {
        return boxes[a].max_corner.x > boxes[b].max_corner.x;
    });
    checkInterruptAfterPass(count);

    result.clear(GeometryType::MultiPolygon);
    for (const UInt32 index : order)
    {
        checkInterrupt(curves.string(index).size());
        result.addPart(curves.string(index));
        result.endPolygon();
    }
    return true;
}

bool BufferEngine::Impl::assemble(Geometry & result)
{
    /// The noding in floating point is not checked, as in PostGIS, unless the distance is zero: the curves
    /// of a buffer cross at good angles. What goes wrong shows itself in the graph.
    noder.node(curves, NodingOptions{}, noded);
    if (distance == 0.0 && !noder.isNoded(noded))
        return false;
    result.clear(GeometryType::MultiPolygon);
    return assembler.build(noded, result) && selectSideFace(true, result);
}

bool BufferEngine::Impl::assembleWithReducedPrecision(const GeometryView & geometry, Geometry & result)
{
    /// `BufferOp.bufferReducedPrecision` of JTS: the buffer on a grid that keeps 12 decimal digits of the largest
    /// coordinate of the buffer, then 11, and so on; the curves are made on the grid and noded by snap-rounding
    /// (`ScaledNoder` with `SnapRoundingNoder`: on the integers that the grid becomes when it is scaled).
    const Float64 buffer_magnitude = input_magnitude + 2 * std::max(distance, 0.0);
    const Float64 digits = std::log(buffer_magnitude) / std::numbers::ln10 + 1.0;
    if (!(std::abs(digits) < 1000))
        return false;
    const int magnitude_digits = static_cast<int>(digits);

    for (int precision_digits = max_precision_digits; precision_digits >= 0; --precision_digits)
    {
        const Float64 scale = std::pow(10.0, precision_digits - magnitude_digits);
        if (!(scale > 0) || !std::isfinite(scale))
            continue;

        curve_builder.setPrecisionScale(scale);
        curves.clear();
        addCurves(geometry);
        curve_builder.setPrecisionScale(0);

        scaled_curves.clear();
        size_t step = 0;
        for (size_t i = 0; i < curves.size(); ++i)
        {
            const size_t begin = scaled_curves.points.size();
            for (const Point & point : curves.string(i))
            {
                /// The curves of a line of millions of points.
                checkInterruptAtStep(step);
                ++step;
                const Point scaled(BufferDetail::roundHalfUp(point.x * scale), BufferDetail::roundHalfUp(point.y * scale));
                if (scaled_curves.points.size() == begin || !(scaled_curves.points.back() == scaled))
                    pushBackWithInterrupt(scaled_curves.points, scaled);
            }
            scaled_curves.finish(begin, curves.tags[i]);
        }

        result.clear(GeometryType::MultiPolygon);
        if (scaled_curves.empty())
            return true;

        NodingOptions options;
        options.method = NodingMethod::SnapRounding;
        options.scale = 1;
        noder.node(scaled_curves, options, noded);
        forEachWithInterrupt(noded.points, [&](Point & point) { point = Point(point.x / scale + 0.0, point.y / scale + 0.0); });
        if (distance == 0.0 && !noder.isNoded(noded))
            continue;
        if (assembler.build(noded, result) && selectSideFace(true, result))
            return true;
    }
    return false;
}

void BufferEngine::Impl::buildPolygons(const GeometryView & geometry, bool keep_largest, Geometry & result)
{
    result.clear(GeometryType::Polygon);
    if (curves.empty())
        return;

    /// The largest coordinate; the curves of a buffer with a huge distance can overflow. Every coordinate is compared
    /// on its own, and so that a NaN fails: the larger of a number and a NaN can be the number.
    Float64 magnitude = 0;
    bool is_finite = true;
    forEachWithInterrupt(curves.points, [&](const Point & point)
    {
        const Float64 x = std::abs(point.x);
        const Float64 y = std::abs(point.y);
        is_finite &= x <= std::numeric_limits<Float64>::max() && y <= std::numeric_limits<Float64>::max();
        magnitude = std::max({magnitude, x, y});
    });
    if (!is_finite)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The buffer has coordinates that are not finite");

    if (tryConvexCurves(result) && selectSideFace(true, result))
        return;

    /// Coordinates of extreme magnitudes are for the general way, which scales them.
    if (TopologyDetail::extremeShift(magnitude) != 0)
    {
        overlay.polygonsByWinding(curves, WindingRule::Positive, result);
        selectSideFace(false, result);
    }
    else if (!assemble(result) && !assembleWithReducedPrecision(geometry, result))
    {
        /// PostGIS has no result here. The general way nodes the curves by snapping.
        curves.clear();
        addCurves(geometry);
        overlay.polygonsByWinding(curves, WindingRule::Positive, result);
        selectSideFace(false, result);
    }

    if (keep_largest)
        BufferDetail::keepLargestPolygon(result, clean_points);
    result.unwrapSingle();
    if (result.empty())
        result.clear(GeometryType::Polygon);
}

BufferEngine::BufferEngine() : impl(std::make_unique<Impl>())
{
}

BufferEngine::~BufferEngine() = default;

void BufferEngine::buffer(const GeometryView & geometry, Float64 distance, const BufferParameters & parameters, Geometry & result)
{
    result.clear(GeometryType::Polygon);
    impl->input_magnitude = BufferDetail::checkedMagnitude(geometry);
    /// As in PostGIS, an empty geometry gives an empty polygon whatever the distance is.
    if (isEmpty(geometry))
        return;
    if (!std::isfinite(distance))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The distance of a buffer must be finite");
    if (std::isnan(parameters.mitre_limit))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The mitre limit of a buffer cannot be NaN");

    /// The curves of a buffer are made of products of three and four coordinates and distances: a geometry or
    /// a distance of an extreme magnitude is moved to the usual ones, and the buffer is moved back (`TopologyScaling.h`).
    if (const int shift = TopologyDetail::extremeShift(
            std::max(impl->input_magnitude, std::abs(distance)), TopologyDetail::usual_exponent_of_four);
        shift != 0) [[unlikely]]
    {
        const TopologyDetail::ShiftedGeometry shifted(geometry, shift);
        buffer(shifted.view, TopologyDetail::shiftLength(distance, shift), parameters, result);
        if (!TopologyDetail::shiftPointsOfLargerResult(result.points, -shift))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The buffer has coordinates that are not finite");
        return;
    }

    impl->distance = parameters.negate_distance ? -distance : distance;
    impl->curve_builder.start(parameters);
    impl->side_element = nullptr;

    if (parameters.is_single_sided)
    {
        impl->bufferSingleSided(geometry, result);
        return;
    }

    impl->curves.clear();
    impl->addCurves(geometry);
    /// An artifact of a buffer with a positive distance of one element is dropped: the buffer is one polygon.
    const bool keep_largest = impl->distance > 0 && BufferDetail::elementCount(geometry) == 1;
    impl->buildPolygons(geometry, keep_largest, result);
}

void BufferEngine::offsetCurve(const GeometryView & geometry, Float64 distance, const BufferParameters & parameters, Geometry & result)
{
    impl->offsetCurve(geometry, distance, parameters, result);
}

void buffer(const GeometryView & geometry, Float64 distance, Geometry & result)
{
    BufferEngine().buffer(geometry, distance, BufferParameters{}, result);
}

void buffer(const GeometryView & geometry, Float64 distance, Int64 quad_segs, Geometry & result)
{
    BufferParameters parameters;
    parameters.quad_segs = std::clamp<Int64>(quad_segs, std::numeric_limits<Int32>::min(), std::numeric_limits<Int32>::max());
    BufferEngine().buffer(geometry, distance, parameters, result);
}

void buffer(const GeometryView & geometry, Float64 distance, std::string_view parameters_text, Geometry & result)
{
    BufferParameters parameters;
    /// As in PostGIS, the parameters of the buffer of an empty geometry are not looked at.
    if (!isEmpty(geometry))
        parseBufferParameters(parameters_text, parameters);
    BufferEngine().buffer(geometry, distance, parameters, result);
}

void offsetCurve(const GeometryView & geometry, Float64 distance, Geometry & result)
{
    BufferEngine().offsetCurve(geometry, distance, BufferParameters{}, result);
}

void offsetCurve(const GeometryView & geometry, Float64 distance, std::string_view parameters_text, Geometry & result)
{
    BufferParameters parameters;
    /// As in PostGIS, the parameters are not looked at if the geometry is returned as it is.
    if (!isEmpty(geometry) && distance != 0.0)
        parseOffsetCurveParameters(parameters_text, parameters);
    BufferEngine().offsetCurve(geometry, distance, parameters, result);
}

}
