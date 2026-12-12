#include <Common/Geometry/BoundingCircle.h>

#include <Common/Exception.h>
#include <Common/Geometry/ConvexHull.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/TopologyScaling.h>

#include <base/defines.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <numbers>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace Geo
{

namespace
{

constexpr Float64 pi = std::numbers::pi;
constexpr Float64 nan = std::numeric_limits<Float64>::quiet_NaN();

inline Float64 distanceSquared(const Point & a, const Point & b)
{
    const Float64 dx = a.x - b.x;
    const Float64 dy = a.y - b.y;
    return dx * dx + dy * dy;
}

struct Circle
{
    Point center;
    Float64 radius_squared = 0;

    /// The points that define the circle are on it only up to the rounding, hence the tolerance: without it
    /// many points on one circle would restart the search again and again.
    [[nodiscard]] bool contains(const Point & point) const
    {
        constexpr Float64 tolerance = 1e-12;
        return distanceSquared(center, point) <= radius_squared * (1 + tolerance);
    }

    [[nodiscard]] bool isFinite() const
    {
        return std::isfinite(center.x) && std::isfinite(center.y) && std::isfinite(radius_squared);
    }
};

/// The circle whose diameter is the segment.
Circle circleOfTwo(const Point & a, const Point & b)
{
    Circle circle;
    circle.center = Point(a.x + (b.x - a.x) / 2, a.y + (b.y - a.y) / 2);
    circle.radius_squared = std::max(distanceSquared(circle.center, a), distanceSquared(circle.center, b));
    return circle;
}

/// The circle through three points. The coordinates are taken relative to the first point,
/// so that the precision does not depend on the distance from the origin.
Circle circleOfThree(const Point & a, const Point & b, const Point & c)
{
    const Float64 bx = b.x - a.x;
    const Float64 by = b.y - a.y;
    const Float64 cx = c.x - a.x;
    const Float64 cy = c.y - a.y;
    const Float64 determinant = 2 * (bx * cy - by * cx);

    if (determinant == 0)
    {
        /// The points are on one line: the circle is of the two that are the farthest apart.
        const Float64 ab = distanceSquared(a, b);
        const Float64 ac = distanceSquared(a, c);
        const Float64 bc = distanceSquared(b, c);
        if (ab >= ac && ab >= bc)
            return circleOfTwo(a, b);
        if (ac >= bc)
            return circleOfTwo(a, c);
        return circleOfTwo(b, c);
    }

    const Float64 b_squared = bx * bx + by * by;
    const Float64 c_squared = cx * cx + cy * cy;
    const Float64 ux = (cy * b_squared - by * c_squared) / determinant;
    const Float64 uy = (bx * c_squared - cx * b_squared) / determinant;

    Circle circle;
    circle.center = Point(a.x + ux, a.y + uy);
    circle.radius_squared
        = std::max({distanceSquared(circle.center, a), distanceSquared(circle.center, b), distanceSquared(circle.center, c)});
    return circle;
}

/// The next state of the linear congruential generator of `shufflePoints`. Its arithmetic is modulo 2^64:
/// the product and the sum wrap around on purpose.
NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 nextShuffleState(UInt64 state)
{
    return state * 6364136223846793005ULL + 1442695040888963407ULL;
}

/// The same order for the same points on every run and every platform.
void shufflePoints(Point * points, size_t count)
{
    UInt64 state = 0x9E3779B97F4A7C15ULL;
    for (size_t i = count; i > 1; --i)
    {
        checkInterruptAtStep(i);
        state = nextShuffleState(state);
        const size_t other = static_cast<size_t>((state >> 33) % i);
        std::swap(points[i - 1], points[other]);
    }
}

/// The smallest circle that contains the points: the algorithm of Welzl in the form of three nested loops
/// (the circle is rebuilt when a point is outside of it: with this point on the boundary, then with two, then with three).
/// The order of the points is random, so the expected time is linear. Returns false if the calculations overflow.
bool smallestCircle(const Point * points, size_t count, Circle & circle)
{
    circle.center = points[0];
    circle.radius_squared = 0;

    for (size_t i = 1; i < count; ++i)
    {
        checkInterruptAtStep(i);
        if (circle.contains(points[i]))
            continue;

        circle.center = points[i];
        circle.radius_squared = 0;
        /// The inner loops start again and again: a long one looks at the query in its steps,
        /// and the steps of the short ones are counted before them.
        checkInterrupt(i & (interrupt_period - 1));
        for (size_t j = 0; j < i; ++j)
        {
            checkInterruptAtStep(j);
            if (circle.contains(points[j]))
                continue;

            circle = circleOfTwo(points[i], points[j]);
            checkInterrupt(j & (interrupt_period - 1));
            for (size_t k = 0; k < j; ++k)
            {
                checkInterruptAtStep(k);
                if (circle.contains(points[k]))
                    continue;
                circle = circleOfThree(points[i], points[j], points[k]);
                if (!circle.isFinite())
                    return false;
            }
            if (!circle.isFinite())
                return false;
        }
    }
    return true;
}

}

bool minimumBoundingCircleOf(const GeometryView & geometry, Point & center, Float64 & radius)
{
    if (isEmpty(geometry))
        return false;

    /// All parts are taken as points, so that the holes of polygons count too, whatever they are.
    GeometryView as_points = geometry;
    as_points.dimension = Dimension::Pointlike;
    as_points.type = GeometryType::MultiPoint;

    Ring hull;
    convexHull(as_points, hull);

    /// The hull is closed: the last point repeats the first one. A hull of points that are on one line is
    /// the two ends of it, and the first of them two more times. There is no hull of points with NaN.
    size_t count = hull.empty() ? 0 : hull.size() - 1;
    if (hull.size() == 4 && hull[0] == hull[2])
        count = 2;

    bool is_finite = count != 0;
    forEachIndexWithInterrupt(0, count, [&](size_t i) { is_finite = is_finite && std::isfinite(hull[i].x) && std::isfinite(hull[i].y); });

    /// The centre of the circle of three points is made of products of three differences of coordinates: a hull
    /// of an extreme magnitude is moved to the usual ones, and the circle is moved back (`TopologyScaling.h`).
    int shift = 0;
    Circle circle;
    if (is_finite)
    {
        Float64 magnitude = 0;
        forEachIndexWithInterrupt(
            0, count, [&](size_t i) { magnitude = std::max({magnitude, std::abs(hull[i].x), std::abs(hull[i].y)}); });
        shift = TopologyDetail::extremeShift(magnitude);
        if (shift != 0) [[unlikely]]
            TopologyDetail::shiftPoints(hull, shift);

        shufflePoints(hull.data(), count);
        is_finite = smallestCircle(hull.data(), count, circle);
    }

    if (!is_finite)
    {
        center = Point(nan, nan);
        radius = nan;
        return true;
    }

    Float64 max_squared = 0;
    forEachIndexWithInterrupt(0, count, [&](size_t i) { max_squared = std::max(max_squared, distanceSquared(circle.center, hull[i])); });

    center = circle.center;
    radius = std::sqrt(max_squared);
    if (shift != 0) [[unlikely]]
    {
        center = Point(TopologyDetail::shiftCoordinate(center.x, -shift), TopologyDetail::shiftCoordinate(center.y, -shift));
        radius = std::scalbn(radius, -shift);
    }
    return true;
}

void minimumBoundingCircle(const GeometryView & geometry, Int64 segments_per_quarter, Geometry & result)
{
    result.clear(GeometryType::Point);

    Point center;
    Float64 radius = 0;
    if (!minimumBoundingCircleOf(geometry, center, radius))
        return;

    if (!(radius > 0))
    {
        result.add(center);
        return;
    }

    /// The number of segments matters only when there is a circle to draw, as in PostGIS.
    constexpr Int64 max_segments_per_quarter = 1'000'000;
    if (segments_per_quarter < 1)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "minimumBoundingCircle: at least one segment per quarter of the circle is needed, got {}", segments_per_quarter);
    if (segments_per_quarter > max_segments_per_quarter)
        throw Exception(
            ErrorCodes::TOO_LARGE_ARRAY_SIZE,
            "minimumBoundingCircle: too many segments per quarter of the circle: {}, the limit is {}",
            segments_per_quarter, max_segments_per_quarter);

    result.type = GeometryType::Polygon;
    const size_t count = 4 * static_cast<size_t>(segments_per_quarter);
    const Float64 step = pi / 2 / static_cast<Float64>(segments_per_quarter);
    /// The sides of the polygon touch the circle, so its vertices are further from the centre.
    const Float64 vertex_radius = radius / std::cos(step / 2);
    /// The circle around coordinates next to the largest number reaches further than the numbers do.
    if (!std::isfinite(center.x - vertex_radius) || !std::isfinite(center.x + vertex_radius)
        || !std::isfinite(center.y - vertex_radius) || !std::isfinite(center.y + vertex_radius))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The bounding circle has coordinates that are not finite");

    result.points.reserve(count + 1);
    for (size_t i = 0; i < count; ++i)
    {
        checkInterruptAtStep(i);
        const Float64 direction = static_cast<Float64>(i) * step;
        result.add(center.x + vertex_radius * std::sin(direction), center.y + vertex_radius * std::cos(direction));
    }
    result.add(Point(result.points[0]));
    result.endPart();
}

void minimumBoundingCircle(const GeometryView & geometry, Geometry & result)
{
    minimumBoundingCircle(geometry, 48, result);
}

namespace
{

/// A point of the input that is not farther from the estimate than this is at the estimate, and a sum of weights
/// that is less than this is nothing to average. These are the limits of PostGIS, they do not depend on the size of the input.
constexpr Float64 median_epsilon = std::numeric_limits<Float64>::epsilon();

/// The largest `Float32` that is not greater than the value, and the smallest one that is not less:
/// the bounding box that PostGIS keeps with a geometry is in single precision, rounded outwards.
Float64 roundedDownToFloat32(Float64 value)
{
    constexpr Float64 max_float = static_cast<Float64>(std::numeric_limits<Float32>::max());
    if (std::isnan(value))
        return value;
    if (value > max_float)
        return max_float;
    if (value < -max_float)
        return -std::numeric_limits<Float64>::infinity();

    Float32 rounded = static_cast<Float32>(value);
    if (static_cast<Float64>(rounded) > value)
        rounded = std::nextafter(rounded, -std::numeric_limits<Float32>::infinity());
    return static_cast<Float64>(rounded);
}

Float64 roundedUpToFloat32(Float64 value)
{
    return -roundedDownToFloat32(-value);
}

class MedianSearch
{
public:
    explicit MedianSearch(const GeometryView & geometry_) : geometry(geometry_) {}

    /// The sum of the distances to the points. A squared distance may overflow, as in PostGIS: then the sum is infinite.
    [[nodiscard]] Float64 cost(const Point & from) const
    {
        Float64 sum = 0;
        forEachPoint(geometry, [&](const Point & point) { sum += std::sqrt(distanceSquared(from, point)); });
        return sum;
    }

    /** One iteration of Weiszfeld: the average of the points weighted by the inverse distances from the estimate.
      * If the estimate is at some of the points, their weights would be infinite; then, by Vardi and Zhang, the average
      * of the other points is taken, and only a part of the step to it is done: `1 / pull` of the way is left, where `pull`
      * is the length of the sum of the unit vectors to the other points.
      *
      * As PostGIS does, the points at the estimate count as one whatever their number, and `1 / pull` is not limited
      * by one. So if the other points pull with less than one, the step goes away from the average: the sum of
      * the distances increases, and that ends the search at the estimate, which is the median then.
      *
      * Returns false if there is nothing to average: all points are at the estimate, or they are too far from it.
      */
    [[nodiscard]] bool next(const Point & current, Point & res) const
    {
        Float64 sum_x = 0;
        Float64 sum_y = 0;
        Float64 sum_weights = 0;
        Float64 pull_x = 0;
        Float64 pull_y = 0;
        bool is_at_point = false;

        forEachPoint(geometry, [&](const Point & point)
        {
            const Float64 distance = std::sqrt(distanceSquared(current, point));
            if (!(distance > median_epsilon))
            {
                is_at_point = true;
                return;
            }
            sum_x += point.x / distance;
            sum_y += point.y / distance;
            sum_weights += 1 / distance;
            pull_x += (point.x - current.x) / distance;
            pull_y += (point.y - current.y) / distance;
        });

        if (sum_weights < median_epsilon)
            return false;

        res = Point(sum_x / sum_weights, sum_y / sum_weights);
        if (is_at_point)
        {
            const Float64 pull = std::sqrt(pull_x * pull_x + pull_y * pull_y);
            if (pull > median_epsilon)
            {
                const Float64 left = 1 / pull;
                res = Point((1 - left) * res.x + left * current.x, (1 - left) * res.y + left * current.y);
            }
        }
        return true;
    }

private:
    const GeometryView & geometry;
};

void checkMedianArgument(const GeometryView & geometry)
{
    if (geometry.type != GeometryType::Point && geometry.type != GeometryType::MultiPoint)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "geometricMedian: the geometry must be a point or a multipoint");
}

}

bool geometricMedian(
    const GeometryView & geometry, Float64 tolerance, Int64 max_iterations, bool fail_if_not_converged, Point & result)
{
    checkMedianArgument(geometry);
    /// A tolerance of NaN passes, as in PostGIS: no decrease is less than it, so all iterations are done.
    if (tolerance < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "geometricMedian: the tolerance must not be negative, got {}", tolerance);
    if (max_iterations < 0)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "geometricMedian: the maximum number of iterations must not be negative, got {}", max_iterations);

    Float64 sum_x = 0;
    Float64 sum_y = 0;
    size_t count = 0;
    forEachPoint(geometry, [&](const Point & point)
    {
        sum_x += point.x;
        sum_y += point.y;
        ++count;
    });
    if (count == 0)
        return false;

    Point current(sum_x / static_cast<Float64>(count), sum_y / static_cast<Float64>(count));

    /// A point is the median of itself without any iteration; a multipoint of one point is not that lucky in PostGIS.
    if (geometry.type == GeometryType::Point)
    {
        result = current;
        return true;
    }

    const MedianSearch search(geometry);
    Float64 current_cost = search.cost(current);
    bool is_converged = false;

    for (Int64 iteration = 0; iteration < max_iterations; ++iteration)
    {
        /// The number of the iterations is an argument, and every iteration goes through all the points.
        checkInterrupt(count);
        Point next;
        if (!search.next(current, next))
        {
            is_converged = true;
            break;
        }

        const Float64 next_cost = search.cost(next);
        if (current_cost - next_cost < tolerance)
        {
            is_converged = true;
            break;
        }

        /// The estimate does not move, and it will not: the rest of the iterations would do nothing.
        if (next == current)
            break;

        current = next;
        current_cost = next_cost;
    }

    if (!is_converged && fail_if_not_converged)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "geometricMedian: the median did not converge within the tolerance {} after {} iterations", tolerance, max_iterations);
    result = current;
    return true;
}

bool geometricMedian(const GeometryView & geometry, Point & result)
{
    checkMedianArgument(geometry);

    Float64 min_x = std::numeric_limits<Float64>::infinity();
    Float64 min_y = min_x;
    Float64 max_x = -min_x;
    Float64 max_y = -min_x;
    bool has_points = false;
    forEachPoint(geometry, [&](const Point & point)
    {
        min_x = std::min(min_x, point.x);
        min_y = std::min(min_y, point.y);
        max_x = std::max(max_x, point.x);
        max_y = std::max(max_y, point.y);
        has_points = true;
    });
    if (!has_points)
        return false;

    /// The default of PostGIS: a millionth of the smaller side of the bounding box, but not less than 1e-8.
    /// The box is the one that PostGIS keeps with the geometry, in single precision: far from the origin
    /// it is noticeably larger than the points.
    /// With a NaN coordinate the tolerance is 1e-8; the result is NaN in any case.
    constexpr Float64 min_tolerance = 1e-8;
    const Float64 width = roundedUpToFloat32(max_x) - roundedDownToFloat32(min_x);
    const Float64 height = roundedUpToFloat32(max_y) - roundedDownToFloat32(min_y);
    return geometricMedian(geometry, std::max(min_tolerance, 1e-6 * std::min(width, height)), 10000, false, result);
}

}

}
