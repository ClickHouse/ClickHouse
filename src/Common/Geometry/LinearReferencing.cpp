#include <Common/Geometry/LinearReferencing.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>

#include <algorithm>
#include <cmath>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace Geo
{

namespace
{

inline Float64 pointDistance(const Point & a, const Point & b)
{
    const Float64 dx = a.x - b.x;
    const Float64 dy = a.y - b.y;
    return std::sqrt(dx * dx + dy * dy);
}

inline Float64 pointDistanceSquared(const Point & a, const Point & b)
{
    const Float64 dx = a.x - b.x;
    const Float64 dy = a.y - b.y;
    return dx * dx + dy * dy;
}

/// The square of a cross product is a product of four differences of coordinates: beyond 1e77 it is infinite, and
/// below 1e-77 it has lost its digits, while the squared distance, which is this square divided by the squared
/// length of the segment, is in the range of `Float64`. The cross product is divided by a power of two here, and
/// the squared length by the square of this power, which changes no digit of them: the quotient is the same number.
NO_INLINE Float64 squaredDistanceToLineOfExtremeNumbers(Float64 cross, Float64 length_squared)
{
    if (!std::isfinite(cross))
        return cross * cross / length_squared;

    int exponent = 0;
    const Float64 mantissa = std::frexp(cross, &exponent);
    return mantissa * mantissa / std::scalbn(length_squared, -2 * exponent);
}

/// The squared distance of a point from the line of a segment: `cross` is the cross product of the segment and
/// of the vector from its start to the point.
inline Float64 squaredDistanceToLine(Float64 cross, Float64 length_squared)
{
    const Float64 square = cross * cross;
    if (std::isnormal(square) || cross == 0) [[likely]]
        return square / length_squared;
    return squaredDistanceToLineOfExtremeNumbers(cross, length_squared);
}

Float64 lineLength(PointsView points)
{
    Float64 sum = 0;
    /// The additions are done in the order of the segments, block by block, with a look at the query between the blocks.
    forEachIndexWithInterrupt(1, points.size(), [&](size_t i) { sum += pointDistance(points[i - 1], points[i]); });
    return sum;
}

/// The point that divides the segment in the ratio; the ends are returned as they are.
inline Point pointOfSegment(const Point & a, const Point & b, Float64 ratio)
{
    if (ratio <= 0)
        return a;
    if (ratio >= 1)
        return b;
    return Point(a.x + ratio * (b.x - a.x), a.y + ratio * (b.y - a.y));
}

/// The points of a `LineString`: of its only part.
PointsView pointsOfLine(const GeometryView & line)
{
    for (const Part & part : line.parts)
        if (part.size != 0)
            return part.points();
    return {};
}

void checkIsLine(const GeometryView & geometry, const char * function)
{
    if (geometry.type != GeometryType::LineString)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}: the first argument is not a line", function);
}

void checkFraction(Float64 fraction, const char * function, const char * argument)
{
    if (!(fraction >= 0 && fraction <= 1))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}: the {} argument is not within [0, 1]: {}", function, argument, fraction);
}

/// Gives the points of a line at fractions of its length that do not decrease from call to call.
class LineWalker
{
public:
    explicit LineWalker(PointsView points_) : points(points_), total(lineLength(points_)) {}

    Point at(Float64 fraction)
    {
        if (total == 0 || fraction <= 0)
            return points.front();
        if (fraction >= 1)
            return points.back();

        while (segment + 1 < points.size())
        {
            checkInterruptAtStep(segment);
            const Float64 segment_fraction = pointDistance(points[segment], points[segment + 1]) / total;
            if (fraction < passed + segment_fraction)
                return pointOfSegment(points[segment], points[segment + 1], (fraction - passed) / segment_fraction);
            passed += segment_fraction;
            ++segment;
        }
        return points.back();
    }

private:
    PointsView points;
    Float64 total;
    /// The current segment and the fraction of the length before it.
    size_t segment = 0;
    Float64 passed = 0;
};

/// Appends the part of the line between the fractions to `result.points`, without points that repeat the previous one.
/// Returns the number of the points.
size_t appendSubstring(PointsView points, Float64 from, Float64 to, Geometry & result)
{
    const size_t start = result.points.size();
    auto add = [&](const Point & point)
    {
        if (result.points.size() == start || !(result.points.back() == point))
            result.add(point);
    };

    const Float64 total = lineLength(points);
    if (total == 0)
    {
        add(points.front());
        return 1;
    }

    Float64 passed = 0;
    bool started = false;
    bool finished = false;
    for (size_t i = 0; i + 1 < points.size() && !finished; ++i)
    {
        checkInterruptAtStep(i);
        const Float64 segment_fraction = pointDistance(points[i], points[i + 1]) / total;
        const Float64 segment_end = passed + segment_fraction;

        if (!started && from < segment_end)
        {
            add(pointOfSegment(points[i], points[i + 1], (from - passed) / segment_fraction));
            started = true;
        }

        if (started)
        {
            /// The end of the line is its last point, whatever the fractions of the segments add up to.
            if (to < 1 && to < segment_end)
            {
                add(pointOfSegment(points[i], points[i + 1], (to - passed) / segment_fraction));
                finished = true;
            }
            else
                add(points[i + 1]);
        }
        passed = segment_end;
    }

    if (!started)
        add(points.back());
    return result.points.size() - start;
}

}

bool lineInterpolatePoint(const GeometryView & line, Float64 fraction, Point & result)
{
    checkIsLine(line, "lineInterpolatePoint");
    checkFraction(fraction, "lineInterpolatePoint", "second");

    const PointsView points = pointsOfLine(line);
    if (points.empty())
        return false;
    result = LineWalker(points).at(fraction);
    return true;
}

void lineInterpolatePoints(const GeometryView & line, Float64 fraction, bool repeat, Geometry & result)
{
    result.clear(GeometryType::Point);
    checkIsLine(line, "lineInterpolatePoints");
    checkFraction(fraction, "lineInterpolatePoints", "second");

    const PointsView points = pointsOfLine(line);
    if (points.empty())
        return;

    LineWalker walker(points);
    if (!repeat || fraction == 0)
    {
        result.add(walker.at(fraction));
        return;
    }

    constexpr Float64 max_count = 10'000'000;
    const Float64 count = std::floor(1.0 / fraction);
    if (!(count <= max_count))
        throw Exception(
            ErrorCodes::TOO_LARGE_ARRAY_SIZE,
            "lineInterpolatePoints: the fraction {} gives too many points (the limit is {})", fraction, max_count);

    const size_t point_count = static_cast<size_t>(count);
    if (point_count > 1)
        result.type = GeometryType::MultiPoint;
    result.points.reserve(point_count);

    /// The fractions are added up, not multiplied: the sum is what PostGIS takes.
    Float64 position = fraction;
    for (size_t i = 0; i < point_count; ++i)
    {
        checkInterrupt();
        result.add(walker.at(position));
        position += fraction;
    }
}

void lineInterpolatePoints(const GeometryView & line, Float64 fraction, Geometry & result)
{
    lineInterpolatePoints(line, fraction, true, result);
}

std::optional<Float64> lineLocatePoint(const GeometryView & line, const GeometryView & point)
{
    checkIsLine(line, "lineLocatePoint");
    if (point.type != GeometryType::Point)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "lineLocatePoint: the second argument is not a point");

    const Point * target = nullptr;
    for (const Part & part : point.parts)
        if (part.size != 0)
            target = part.data;
    if (!target)
        return std::nullopt;

    const PointsView points = pointsOfLine(line);
    if (points.size() < 2)
        return 0.0;

    /// The first of the nearest segments, and the nearest point of it.
    ///
    /// The squared distance to the inside of a segment is the squared cross product over the squared length
    /// (the distance to the line of the segment), not the distance to the projected point: two segments of a line
    /// that goes back along itself, or two segments at the same distance on two sides, give equal numbers then
    /// (exactly equal if the coordinates are whole numbers), and the first one stays, as in PostGIS.
    Float64 min_distance_squared = std::numeric_limits<Float64>::infinity();
    size_t nearest_segment = 0;
    Point nearest = points[0];
    for (size_t i = 0; i + 1 < points.size(); ++i)
    {
        checkInterruptAtStep(i);
        const Point & a = points[i];
        const Point & b = points[i + 1];
        const Float64 dx = b.x - a.x;
        const Float64 dy = b.y - a.y;
        const Float64 length_squared = dx * dx + dy * dy;

        Point projection = a;
        Float64 distance_squared = 0;
        const Float64 r = length_squared != 0 ? ((target->x - a.x) * dx + (target->y - a.y) * dy) / length_squared : 0;
        if (length_squared == 0 || r < 0)
        {
            distance_squared = pointDistanceSquared(*target, a);
        }
        else if (r > 1)
        {
            projection = b;
            distance_squared = pointDistanceSquared(*target, b);
        }
        else
        {
            projection = Point(a.x + r * dx, a.y + r * dy);
            const Float64 cross = (a.y - target->y) * dx - (a.x - target->x) * dy;
            distance_squared = squaredDistanceToLine(cross, length_squared);
        }

        if (distance_squared < min_distance_squared)
        {
            min_distance_squared = distance_squared;
            nearest_segment = i;
            nearest = projection;
        }
    }

    /// The end of the line is exactly 1.
    if (nearest_segment + 2 == points.size() && nearest == points.back())
        return 1.0;

    const Float64 total = lineLength(points);
    if (total == 0)
        return 0.0;

    Float64 before = 0;
    forEachIndexWithInterrupt(0, nearest_segment, [&](size_t i) { before += pointDistance(points[i], points[i + 1]); });
    before += pointDistance(points[nearest_segment], nearest);
    return before / total;
}

bool lineSubstring(const GeometryView & line, Float64 from, Float64 to, Geometry & result)
{
    result.clear(GeometryType::LineString);
    if (line.type != GeometryType::LineString && line.type != GeometryType::MultiLineString)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "lineSubstring: the first argument is not a line");
    checkFraction(from, "lineSubstring", "second");
    checkFraction(to, "lineSubstring", "third");
    if (from > to)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "lineSubstring: the second argument must not be greater than the third one");

    if (isEmpty(line))
        return false;

    if (line.type == GeometryType::LineString)
    {
        const PointsView points = pointsOfLine(line);
        if (from == to)
        {
            result.type = GeometryType::Point;
            result.add(LineWalker(points).at(from));
            return true;
        }
        if (appendSubstring(points, from, to, result) == 1)
            result.type = GeometryType::Point;
        return true;
    }

    /// The fractions are of the total length of the lines; every line takes its share of them.
    /// The bounds of a line are the sums of the lengths before and up to its end divided by the total length.
    /// They are computed in the same order as the total length, so they never decrease, and the bound after the last line
    /// with a length is exactly 1: the sum of the rounded shares could be more or less than 1 instead.
    Float64 total = 0;
    size_t last_nonzero_part = 0;
    for (size_t i = 0; i < line.parts.size(); ++i)
    {
        checkInterrupt();
        const Float64 length = lineLength(line.parts[i].points());
        total += length;
        if (length != 0)
            last_nonzero_part = i;
    }

    const auto line_fraction = [](Float64 fraction, Float64 line_begin, Float64 line_end)
    {
        /// The ends of the line are taken exactly, so that the rounding does not move them.
        if (fraction <= line_begin)
            return 0.0;
        if (fraction >= line_end)
            return 1.0;
        return std::clamp((fraction - line_begin) / (line_end - line_begin), 0.0, 1.0);
    };

    if (from == to)
    {
        /// Equal fractions are a point. The fraction 1 is the end of the last line with a length, even if the bounds
        /// of the lines after the rounding make it also the end of a previous line or the whole of a very short last line.
        /// Any other fraction is taken on the first line that reaches it.
        result.type = GeometryType::Point;
        Float64 length_before = 0;
        for (size_t part_index = 0; part_index < line.parts.size(); ++part_index)
        {
            checkInterrupt();
            const Part & part = line.parts[part_index];
            if (part.size == 0)
                continue;

            const PointsView points = part.points();
            if (total == 0)
            {
                result.add(points.front());
                return true;
            }

            const Float64 length = lineLength(points);
            const Float64 line_begin = length_before / total;
            length_before += length;
            const Float64 line_end = length_before / total;

            if (from >= 1)
            {
                if (part_index == last_nonzero_part)
                {
                    result.add(points.back());
                    return true;
                }
                continue;
            }

            if (from <= line_end)
            {
                result.add(length == 0 ? points.front() : LineWalker(points).at(line_fraction(from, line_begin, line_end)));
                return true;
            }
        }
        throw Exception(ErrorCodes::LOGICAL_ERROR, "lineSubstring: no line of a non-empty MultiLineString contains the fraction {}", from);
    }

    result.type = GeometryType::MultiLineString;
    bool has_point = false;
    Point first_point;
    Float64 length_before = 0;
    for (const Part & part : line.parts)
    {
        checkInterrupt();
        if (part.size == 0)
            continue;

        const PointsView points = part.points();
        const Float64 length = lineLength(points);
        const Float64 line_begin = total == 0 ? 0 : length_before / total;
        length_before += length;
        const Float64 line_end = total == 0 ? 0 : length_before / total;

        if (total != 0 && (to < line_begin || from > line_end))
            continue;

        const size_t start = result.points.size();
        size_t count = 1;
        if (length == 0)
            result.add(points.front());
        else
        {
            /// A line with a length can have equal bounds after the rounding: a very short line after a long one.
            /// The range is closed, so it has the whole of such a line where its end reaches the bounds: the end of the range
            /// is taken at the end of the line first. The start of the range is not past the end of the line here.
            const Float64 line_from = line_fraction(from, line_begin, line_end);
            const Float64 line_to = to >= line_end ? 1.0 : line_fraction(to, line_begin, line_end);
            if (line_from == line_to)
                result.add(LineWalker(points).at(line_from));
            else
                count = appendSubstring(points, line_from, line_to, result);
        }

        if (count >= 2)
            result.endPart();
        else
        {
            /// The range only touches the line.
            if (!has_point)
                first_point = result.points[start];
            has_point = true;
            result.points.resize(start);
        }
    }

    if (result.part_ends.empty())
    {
        if (!has_point)
            return false;
        result.clear(GeometryType::Point);
        result.add(first_point);
    }
    return true;
}

}

}
