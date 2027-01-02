#include <Common/Geometry/Hulls.h>

#include <Common/Geometry/ConvexHull.h>
#include <Common/Geometry/Interrupt.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <span>
#include <utility>

namespace DB::Geo
{

namespace
{

/// Multiplies the x and the y coordinates by powers of two, which is exact unless a result is subnormal.
void scaleByPowersOfTwo(std::span<Point> points, int x_exponent, int y_exponent)
{
    /// A multiplication by a power of two rounds the same as `std::ldexp`, and it is much faster.
    auto is_normal_exponent = [](int exponent) { return exponent >= -1022 && exponent <= 1023; };
    if (is_normal_exponent(x_exponent) && is_normal_exponent(y_exponent))
    {
        const Float64 x_factor = std::ldexp(1.0, x_exponent);
        const Float64 y_factor = std::ldexp(1.0, y_exponent);
        forEachWithInterrupt(points, [&](Point & point) { point = Point(point.x * x_factor, point.y * y_factor); });
        return;
    }
    forEachWithInterrupt(points, [&](Point & point)
    {
        point = Point(std::ldexp(point.x, x_exponent), std::ldexp(point.y, y_exponent));
    });
}

int exponentOf(Float64 value)
{
    return value == 0 || std::isinf(value) ? 0 : std::ilogb(value);
}

/// A `Float64` with a separate exponent, so that sums and products of any coordinates neither overflow nor underflow.
class FloatWithExponent
{
public:
    explicit FloatWithExponent(Float64 value) : FloatWithExponent(value, 0) {}
    explicit operator Float64() const { return std::ldexp(mantissa, exponent); }

    friend FloatWithExponent operator*(FloatWithExponent a, FloatWithExponent b)
    {
        return {a.mantissa * b.mantissa, a.exponent + b.exponent};
    }
    friend FloatWithExponent operator/(FloatWithExponent a, FloatWithExponent b)
    {
        return {a.mantissa / b.mantissa, a.exponent - b.exponent};
    }
    friend FloatWithExponent operator+(FloatWithExponent a, FloatWithExponent b)
    {
        const int larger = std::max(a.exponent, b.exponent);
        return {std::ldexp(a.mantissa, a.exponent - larger) + std::ldexp(b.mantissa, b.exponent - larger), larger};
    }
    friend FloatWithExponent operator-(FloatWithExponent a, FloatWithExponent b) { return a + FloatWithExponent(-b.mantissa, b.exponent); }
    friend bool operator<(FloatWithExponent a, FloatWithExponent b) { return (a - b).mantissa < 0; }
    friend bool operator>(FloatWithExponent a, FloatWithExponent b) { return (a - b).mantissa > 0; }
    friend bool operator==(FloatWithExponent a, FloatWithExponent b) { return (a - b).mantissa == 0; }

private:
    /// Zero gets the lowest exponent, so that adding it does not round the other number.
    static constexpr int zero_exponent = std::numeric_limits<int>::min() / 4;

    FloatWithExponent(Float64 value, int extra_exponent)
        : mantissa(std::frexp(value, &exponent))
    {
        exponent = mantissa == 0 ? zero_exponent : exponent + extra_exponent;
    }

    Float64 mantissa;
    int exponent;
};

/// Which of the rectangles of the same area is taken, and from which corner the ring starts.
enum class RectangleOrder : UInt8
{
    /// The first one in the order of the calipers; the ring starts from the leftmost corner (the lowest of them).
    FromLeftmostCorner,
    /// The first one in the order of the edges of the clockwise hull from its lowest vertex (the leftmost of them);
    /// the ring starts from the corner behind the start of this edge. This is the order of PostGIS.
    FromHullEdge,
};

/// The rotating calipers of `minimumRotatedRectangleImpl`, on a clockwise convex ring.
/// With `Float64`, the largest absolute value of a coordinate must be around 2^400.
/// `max_coordinate` is the largest absolute value of a corner that stays finite when the ring is scaled back.
template <typename Number>
void replaceWithMinimumRotatedRectangle(Ring & points, Float64 max_coordinate, RectangleOrder order)
{
    auto equals = [](const Point & a, const Point & b) { return a.x == b.x && a.y == b.y; };

    /// The vertices without repetitions and without the closing point.
    const size_t size_with_repetitions = points.size();
    points.erase(std::unique(points.begin(), points.end(), equals), points.end());
    checkInterruptAfterPass(size_with_repetitions);
    if (points.size() > 1 && equals(points.front(), points.back()))
        points.pop_back();

    if (points.empty())
        return;

    if (points.size() == 1)
    {
        const Point point = points.front();
        points.assign(5, point);
        return;
    }

    /// The calipers go counterclockwise, so that the inside of the polygon is to the left of every edge.
    reverseWithInterrupt(points.data(), points.data() + points.size());

    const size_t n = points.size();
    /// The loops of the calipers have a call in their rare branch, so they read the vertices by a pointer that is
    /// a local variable: the pointer inside the ring would be loaded again on every step.
    const Point * const vertices = points.data();
    auto next = [n](size_t i) { return i + 1 == n ? 0 : i + 1; };
    auto x = [vertices](size_t i) { return Number(vertices[i].x); };
    auto y = [vertices](size_t i) { return Number(vertices[i].y); };

    /// The clockwise hull of PostGIS starts from its lowest vertex, and its edge number `k` is the edge of
    /// the calipers number `start - 1 - k` (modulo `n`).
    size_t start = 0;
    if (order == RectangleOrder::FromHullEdge)
    {
        forEachIndexWithInterrupt(1, n, [&](size_t i)
        {
            if (vertices[i].y < vertices[start].y || (vertices[i].y == vertices[start].y && vertices[i].x < vertices[start].x))
                start = i;
        });
    }
    auto hull_edge_number = [&](size_t i) { return (start + 2 * n - 1 - i) % n; };

    /// Brings back the values multiplied by an edge scaled to 2^600, see below. It is exact unless a result is subnormal.
    constexpr bool scale_edges = std::is_same_v<Number, Float64>;
    const Number down(scale_edges ? 0x1p-600 : 1.0);
    const Number zero(0.0);

    Number min_area = zero;
    size_t min_area_edge = 0;
    std::array<Point, 4> corners{};
    bool corners_are_finite = false;
    /// Of the rectangles with the same area up to rounding, one whose corners fit in `Float64` is taken.
    const Number almost_one(1 + 0x1p-40);
    size_t right = 0; /// The farthest vertex along the edge.
    size_t top = 0; /// The farthest vertex across the edge.
    size_t left = 0; /// The farthest vertex back along the edge.
    /// An edge is a step, and so is every move of the three vertices: at the first edge they go around
    /// most of the polygon, and in total every one of them goes around it once. The loops of the moves are
    /// a few instructions, so a ring that is shorter than what is between two looks at the query is counted
    /// at once, and only a longer one counts its steps on the way (in a local variable: a load and a store
    /// of the thread-local count on every step would be the slowest of these instructions).
    const bool is_long = n >= interrupt_period;
    if (!is_long)
        checkInterrupt(4 * n);
    size_t steps = 0;
    for (size_t i = 0; i < n; ++i)
    {
        if (is_long)
        {
            checkInterruptAtStep(steps);
            ++steps;
        }

        /// Only the direction of the edge matters, so it is multiplied by a power of two that brings its larger coordinate
        /// to 2^600. Then its products with the differences of coordinates neither overflow nor underflow,
        /// even for a short edge, or for a long edge with a tiny difference in the other coordinate.
        /// `FloatWithExponent` needs no scaling.
        Number ex = x(next(i)) - x(i);
        Number ey = y(next(i)) - y(i);
        if constexpr (scale_edges)
        {
            const int edge_scale = 600 - std::ilogb(std::max(std::abs(ex), std::abs(ey)));
            ex = std::ldexp(ex, edge_scale);
            ey = std::ldexp(ey, edge_scale);
        }
        /// Everything along and across the edge is multiplied by its length, which needs no square root,
        /// and that keeps the rounding small.
        const Number squared_length = (ex * down) * (ex * down) + (ey * down) * (ey * down);
        auto along = [&](Number dx, Number dy) { return dx * ex + dy * ey; };
        auto across = [&](Number dx, Number dy) { return dy * ex - dx * ey; };
        auto along_step = [&](size_t j) { return along(x(next(j)) - x(j), y(next(j)) - y(j)); };
        auto across_step = [&](size_t j) { return across(x(next(j)) - x(j), y(next(j)) - y(j)); };
        auto along_from_edge = [&](size_t j) { return along(x(j) - x(i), y(j) - y(i)) * down; };
        auto across_from_edge = [&](size_t j) { return across(x(j) - x(i), y(j) - y(i)) * down; };
        auto steps_from_edge = [&](size_t j) { return (j + n - i) % n; };

        /// Go until the next edge turns by 90, 180 and 270 degrees from the current one. The directions of the edges
        /// are compared, not the positions of the vertices, because a short edge can round to no change of position.
        if (right == i)
            right = next(i);
        while (right != i && along_step(right) > zero)
        {
            if (is_long)
            {
                checkInterruptAtStep(steps);
                ++steps;
            }
            right = next(right);
        }
        /// `top` and `left` continue from `right` if they are behind it, as at the start, or at the start of the edge.
        /// `left` does not continue from `top`: on a nearly flat polygon rounding can carry `top` around to the start of the edge.
        if (steps_from_edge(top) < steps_from_edge(right))
            top = right;
        while (top != i && across_step(top) > zero)
        {
            if (is_long)
            {
                checkInterruptAtStep(steps);
                ++steps;
            }
            top = next(top);
        }
        if (steps_from_edge(left) < steps_from_edge(right))
            left = right;
        /// An edge turned by exactly 90 degrees goes neither along nor back, and `left` passes it.
        while (left != i && (along_step(left) < zero || (along_step(left) == zero && across_step(left) > zero)))
        {
            if (is_long)
            {
                checkInterruptAtStep(steps);
                ++steps;
            }
            left = next(left);
        }

        const Number area = (along_from_edge(right) - along_from_edge(left)) / squared_length * across_from_edge(top);
        bool is_better = i == 0 || area < min_area || (!corners_are_finite && !(min_area * almost_one < area));
        if (!is_better && order == RectangleOrder::FromHullEdge)
            is_better = area == min_area && hull_edge_number(i) < hull_edge_number(min_area_edge);
        if (is_better)
        {
            min_area = area;
            min_area_edge = i;
            const Number min_along = along_from_edge(left) / squared_length;
            const Number max_along = along_from_edge(right) / squared_length;
            const Number height = across_from_edge(top) / squared_length;
            /// The corner at `a` along the edge from the vertex `along_vertex` and at `c` across it from the vertex `across_vertex`.
            /// If the edge is parallel to an axis, the coordinates of these vertices are the exact ones.
            auto corner = [&](size_t along_vertex, Number a, size_t across_vertex, Number c)
            {
                if (ey == zero)
                    return Point(vertices[along_vertex].x, vertices[across_vertex].y);
                if (ex == zero)
                    return Point(vertices[across_vertex].x, vertices[along_vertex].y);
                return Point(Float64(x(i) + (a * ex - c * ey) * down), Float64(y(i) + (a * ey + c * ex) * down));
            };
            /// Clockwise, as the rings of convex hulls.
            corners = {corner(left, min_along, i, zero), corner(left, min_along, top, height),
                corner(right, max_along, top, height), corner(right, max_along, i, zero)};
            corners_are_finite = std::ranges::all_of(corners, [&](const Point & p)
            {
                return std::abs(p.x) <= max_coordinate && std::abs(p.y) <= max_coordinate;
            });
        }
    }

    if (order == RectangleOrder::FromHullEdge)
    {
        /// The clockwise hull goes along the edge in the opposite direction, so its start is the far end of the edge.
        std::rotate(corners.begin(), corners.begin() + 3, corners.end());
    }
    else
    {
        /// Start from the leftmost corner, as a convex hull does.
        std::rotate(
            corners.begin(), std::ranges::min_element(corners, {}, [](const Point & p) { return std::pair(p.x, p.y); }), corners.end());
    }
    points.assign(corners.begin(), corners.end());
    points.push_back(corners.front());
}

/// Replaces a convex polygon with the rectangle of the smallest area that contains it, found with rotating calipers:
/// one of its sides lies on an edge of the polygon, so it is enough to try every edge, and the vertices
/// that are the farthest along and across an edge only move forward when going to the next edge.
/// It works in place on the ring of the polygon, which is memory tracked, without allocating anything else.
/// The complexity is linear in the number of vertices: none of the three vertices passes the current edge,
/// so each goes around the polygon at most twice, even with rounding errors.
void minimumRotatedRectangleImpl(Ring & ring, RectangleOrder order)
{
    /// Bring the largest coordinate to 2^400 and back, which changes no rounding. Then no product of the calipers overflows,
    /// and the area of a rectangle that is not flat does not underflow, even if one axis is much smaller than the other.
    Float64 max_abs = 0;
    Float64 min_abs = std::numeric_limits<Float64>::infinity(); /// The smallest nonzero absolute value.
    forEachWithInterrupt(ring, [&](const Point & point)
    {
        for (const Float64 value : {std::abs(point.x), std::abs(point.y)})
        {
            max_abs = std::max(max_abs, value);
            if (value != 0)
                min_abs = std::min(min_abs, value);
        }
    });
    const int scale = max_abs == 0 ? 0 : exponentOf(max_abs) - 400;

    /// Scaling down would round the coordinates that become subnormal, so then it computes with separate exponents.
    if (scale > 0 && exponentOf(min_abs) - scale < -1022)
    {
        replaceWithMinimumRotatedRectangle<FloatWithExponent>(ring, std::numeric_limits<Float64>::max(), order);
        return;
    }

    if (scale != 0)
        scaleByPowersOfTwo(ring, -scale, -scale);

    replaceWithMinimumRotatedRectangle<Float64>(ring, std::ldexp(std::numeric_limits<Float64>::max(), -scale), order);

    if (scale != 0)
        scaleByPowersOfTwo(ring, scale, scale);
}

/// The ring of `convexHull` for points on one line (or for one point): the two ends, and the first of them two more times.
bool isFlatHull(const Ring & hull)
{
    return hull.size() == 4 && hull[2] == hull[0] && hull[3] == hull[0];
}

bool isLower(const Point & a, const Point & b)
{
    return a.y < b.y || (a.y == b.y && a.x < b.x);
}

/// Calls `f(const Point &)` for the points that `convexHull` looks at: of an areal geometry only the exterior rings.
template <typename F>
void forEachHullPoint(const GeometryView & geometry, F && f)
{
    const bool is_areal = geometry.dimension == Dimension::Areal;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        if (!is_areal || part.starts_polygon)
        {
            for (size_t i = 0; i < part.size; ++i)
            {
                checkInterruptAtStep(i);
                f(part.data[i]);
            }
        }
    }
}

}

void minimumRotatedRectangle(Ring & ring)
{
    minimumRotatedRectangleImpl(ring, RectangleOrder::FromLeftmostCorner);
}

void convexHullGeometry(const GeometryView & geometry, Geometry & result)
{
    Ring hull;
    convexHull(geometry, hull);

    if (hull.empty())
    {
        /// An empty geometry is returned as it is, with its empty elements.
        result.assign(geometry);
        result.ringToPolygon();
        return;
    }

    if (isFlatHull(hull))
    {
        const Point left = hull[0];
        const Point right = hull[1];
        if (left == right)
        {
            result.clear(GeometryType::Point);
            result.add(left);
            return;
        }

        /// Two distinct points stay in the order of the geometry; the ends of more points are ordered from the lowest one.
        bool has_other_points = false;
        bool is_first = true;
        bool starts_from_right = false;
        forEachHullPoint(geometry, [&](const Point & point)
        {
            if (is_first)
            {
                starts_from_right = point == right;
                is_first = false;
            }
            if (!(point == left) && !(point == right))
                has_other_points = true;
        });
        const bool right_is_first = has_other_points ? isLower(right, left) : starts_from_right;

        result.clear(GeometryType::LineString);
        result.add(right_is_first ? right : left);
        result.add(right_is_first ? left : right);
        return;
    }

    /// The same clockwise ring from the lowest vertex.
    const size_t n = hull.size() - 1;
    size_t start = 0;
    forEachIndexWithInterrupt(1, n, [&](size_t i)
    {
        if (isLower(hull[i], hull[start]))
            start = i;
    });

    result.clear(GeometryType::Polygon);
    result.points.reserve(n + 1);
    forEachIndexWithInterrupt(0, n, [&](size_t i) { result.add(hull[(start + i) % n]); });
    result.add(hull[start]);
    result.endPart();
}

void orientedEnvelope(const GeometryView & geometry, Geometry & result)
{
    Ring hull;
    convexHull(geometry, hull);

    if (hull.empty())
    {
        result.clear(GeometryType::Polygon);
        return;
    }

    if (isFlatHull(hull))
    {
        if (hull[0] == hull[1])
        {
            result.clear(GeometryType::Point);
            result.add(hull[0]);
            return;
        }
        result.clear(GeometryType::LineString);
        result.add(hull[0]);
        result.add(hull[1]);
        return;
    }

    minimumRotatedRectangleImpl(hull, RectangleOrder::FromHullEdge);
    result.clear(GeometryType::Polygon);
    result.add(PointsView(hull.data(), hull.size()));
    result.endPart();
}

}
