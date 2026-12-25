#include <Common/Geometry/Angles.h>

#include <Common/Exception.h>
#include <Common/Geometry/TopologyScaling.h>
#include <Common/Geometry/WideExponent.h>

#include <cmath>
#include <limits>
#include <numbers>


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

constexpr Float64 pi = std::numbers::pi;

/// The point of a geometry of the type `Point`, or nullptr if it is empty.
const Point * pointOf(const GeometryView & geometry, const char * function)
{
    if (geometry.type != GeometryType::Point)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}: the arguments must be points", function);
    for (const Part & part : geometry.parts)
        if (part.size != 0)
            return part.data;
    return nullptr;
}

const Point & nonEmptyPointOf(const GeometryView & geometry, const char * function)
{
    const Point * point = pointOf(geometry, function);
    if (!point)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}: a point is empty", function);
    return *point;
}

/// The azimuth of the direction from `from` to `to`; false if the points are equal.
bool azimuthOf(const Point & from, const Point & to, Float64 & result)
{
    if (from == to)
        return false;
    result = pi / 2 - std::atan2(to.y - from.y, to.x - from.x);
    if (result < 0)
        result += 2 * pi;
    return true;
}

/// The angle from the direction `a1 -> a2` clockwise to the direction `b1 -> b2`.
std::optional<Float64> angleBetween(const Point & a1, const Point & a2, const Point & b1, const Point & b2)
{
    Float64 first = 0;
    Float64 second = 0;
    if (!azimuthOf(a1, a2, first) || !azimuthOf(b1, b2, second))
        return std::nullopt;

    Float64 result = second - first;
    if (result < 0)
        result += 2 * pi;
    return result;
}

/// The point at `distance` from `b` along the direction from `a` to `b`, where the plain formula has a step that is
/// not a usual number of `Float64`: the same formula in numbers with a wide exponent, which has the digits that
/// the plain one has for the same points in another unit. A coordinate that is beyond the range is infinite.
NO_INLINE Point projectOfAnyMagnitude(const Point & a, const Point & b, Float64 distance)
{
    if (a == b)
        return b;

    const WideExponent dx = WideExponent(b.x) - WideExponent(a.x);
    const WideExponent dy = WideExponent(b.y) - WideExponent(a.y);
    const WideExponent ratio = WideExponent(distance) / (dx * dx + dy * dy).squareRoot();
    return Point((WideExponent(b.x) + dx * ratio).value(), (WideExponent(b.y) + dy * ratio).value());
}

/// The first and the last points of a non-empty `LineString`.
bool endsOfLine(const GeometryView & line, Point & first, Point & last)
{
    if (line.type != GeometryType::LineString)
        return false;
    for (const Part & part : line.parts)
    {
        if (part.size != 0)
        {
            first = part.data[0];
            last = part.data[part.size - 1];
            return true;
        }
    }
    return false;
}

}

std::optional<Float64> azimuth(const GeometryView & from, const GeometryView & to)
{
    const Point & a = nonEmptyPointOf(from, "azimuth");
    const Point & b = nonEmptyPointOf(to, "azimuth");

    Float64 result = 0;
    if (!azimuthOf(a, b, result))
        return std::nullopt;
    return result;
}

std::optional<Float64> angle(const GeometryView & p1, const GeometryView & p2, const GeometryView & p3)
{
    const Point & a = nonEmptyPointOf(p1, "angle");
    const Point & b = nonEmptyPointOf(p2, "angle");
    const Point & c = nonEmptyPointOf(p3, "angle");
    return angleBetween(b, a, b, c);
}

std::optional<Float64> angle(const GeometryView & p1, const GeometryView & p2, const GeometryView & p3, const GeometryView & p4)
{
    const Point * d = pointOf(p4, "angle");
    if (!d)
        return angle(p1, p2, p3);

    const Point & a = nonEmptyPointOf(p1, "angle");
    const Point & b = nonEmptyPointOf(p2, "angle");
    const Point & c = nonEmptyPointOf(p3, "angle");
    return angleBetween(a, b, c, *d);
}

std::optional<Float64> angle(const GeometryView & line1, const GeometryView & line2)
{
    Point a;
    Point b;
    Point c;
    Point d;
    if (!endsOfLine(line1, a, b) || !endsOfLine(line2, c, d))
        return std::nullopt;
    return angleBetween(a, b, c, d);
}

bool project(const GeometryView & point, Float64 distance, Float64 azimuth, Point & result)
{
    const Point * from = pointOf(point, "project");
    if (!from)
        return false;

    /// The azimuth is brought to [0, 2 * pi) and turned into the angle from the X axis counterclockwise, in (0, 2 * pi].
    /// The remainder is exact, so a large azimuth loses nothing here.
    Float64 turn = std::fmod(azimuth, 2 * pi);
    if (turn < 0)
        turn += 2 * pi;
    Float64 slope = pi / 2 - turn;
    if (slope <= 0)
        slope += 2 * pi;

    result = Point(from->x + distance * std::cos(slope), from->y + distance * std::sin(slope));
    return true;
}

bool project(const GeometryView & from, const GeometryView & to, Float64 distance, Point & result)
{
    const Point * a = pointOf(from, "project");
    const Point * b = pointOf(to, "project");
    if (!a || !b)
        return false;

    const Float64 dx = b->x - a->x;
    const Float64 dy = b->y - a->y;
    const Float64 length = std::sqrt(dx * dx + dy * dy);

    /// The length is not to be trusted if the squares are not numbers or lost their digits: the points are far
    /// from each other or close to each other for `Float64`, or they are at the two ends of its range.
    if (TopologyDetail::isUsualLength(length)) [[likely]]
    {
        /// The quotient is not a usual number if the distance is of quite another magnitude than the length:
        /// it is infinite, and so is the result, or it is below the least normal number, where it has lost digits.
        const Float64 ratio = distance / length;
        result = Point(b->x + dx * ratio, b->y + dy * ratio);
        if (std::isfinite(result.x) && std::isfinite(result.y)
            && (std::abs(ratio) >= std::numeric_limits<Float64>::min() || distance == 0)) [[likely]]
            return true;
    }

    result = projectOfAnyMagnitude(*a, *b, distance);
    return true;
}

}

}
