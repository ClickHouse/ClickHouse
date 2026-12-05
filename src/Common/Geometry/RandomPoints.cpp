#include <Common/Geometry/RandomPoints.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/PolygonTriangulation.h>
#include <Common/Geometry/Predicates.h>

#include <base/defines.h>

#include <algorithm>
#include <bit>
#include <cmath>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

}

namespace DB::Geo
{

namespace
{

/// xoshiro256** of Blackman and Vigna, with the state filled by SplitMix64 from the seed, as its authors advise.
/// It is written here, and the numbers are turned into coordinates by hand, so that a seed gives the same points
/// with every compiler and standard library.
class RandomGenerator
{
public:
    /// The arithmetic of the generator is modulo 2^64.
    NO_SANITIZE_UNSIGNED_OVERFLOW explicit RandomGenerator(UInt64 seed)
    {
        for (UInt64 & word : state)
        {
            seed += 0x9E3779B97F4A7C15ULL;
            UInt64 z = seed;
            z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
            z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
            word = z ^ (z >> 31);
        }
    }

    NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 next()
    {
        const UInt64 value = std::rotl(state[1] * 5, 7) * 9;
        const UInt64 shifted = state[1] << 17;
        state[2] ^= state[0];
        state[3] ^= state[1];
        state[1] ^= state[2];
        state[0] ^= state[3];
        state[2] ^= shifted;
        state[3] = std::rotl(state[3], 45);
        return value;
    }

    /// A multiple of 2^-53 in [0, 1), every one with the same probability.
    Float64 nextFraction() { return static_cast<Float64>(next() >> 11) * 0x1p-53; }

private:
    UInt64 state[4] = {};
};

/// The points of the ring are not on one line.
bool hasArea(PointsView ring)
{
    size_t second = 1;
    while (second < ring.size() && ring[second] == ring[0])
    {
        checkInterruptAtStep(second);
        ++second;
    }
    for (size_t i = second + 1; i < ring.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (sideExact(ring[0], ring[second], ring[i]) != 0)
            return true;
    }
    return false;
}

struct Triangle
{
    Point a;
    Point b;
    Point c;
    /// The side of the line from `a` to `b` where `c` is, as `sideExact` tells it.
    int side = 0;
};

/// The table for choosing a triangle with the probability proportional to its weight in constant time.
/// A column is chosen uniformly; it belongs to its own triangle with the probability `own_share`
/// and to the triangle `alias` otherwise.
struct AliasTable
{
    Vector<Float64> own_share;
    Vector<UInt32> alias;

    /// The weights are positive, and their sum is `total`.
    void build(const Vector<Float64> & weights, Float64 total)
    {
        const size_t size = weights.size();
        resizeWithInterrupt(own_share, size);
        resizeWithInterrupt(alias, size);

        /// The shares of the columns, with the average 1. The triangles with less than that are filled up
        /// from the triangles with more, one at a time.
        Vector<UInt32> small;
        Vector<UInt32> large;
        const Float64 scale = static_cast<Float64>(size) / total;
        for (size_t i = 0; i < size; ++i)
        {
            checkInterruptAtStep(i);
            own_share[i] = weights[i] * scale;
            alias[i] = static_cast<UInt32>(i);
            (own_share[i] < 1 ? small : large).push_back(static_cast<UInt32>(i));
        }
        while (!small.empty() && !large.empty())
        {
            checkInterrupt();
            const UInt32 less = small.back();
            const UInt32 more = large.back();
            small.pop_back();
            large.pop_back();
            alias[less] = more;
            own_share[more] = (own_share[more] + own_share[less]) - 1;
            (own_share[more] < 1 ? small : large).push_back(more);
        }
        /// What is left differs from 1 only by the rounding errors.
        for (const UInt32 i : small)
            own_share[i] = 1;
        checkInterruptAfterPass(small.size());
        for (const UInt32 i : large)
            own_share[i] = 1;
        checkInterruptAfterPass(large.size());
    }

    size_t choose(RandomGenerator & generator) const
    {
        const size_t size = own_share.size();
        const size_t column = std::min(static_cast<size_t>(generator.nextFraction() * static_cast<Float64>(size)), size - 1);
        return generator.nextFraction() < own_share[column] ? column : alias[column];
    }
};

/// How many times a point is chosen in a triangle before a vertex is taken. A point is outside of its triangle
/// only by the rounding of its coordinates, so more than one attempt is needed only for the triangles that are
/// a few units of the last place wide.
constexpr size_t max_attempts = 8;

Point choosePoint(const Triangle & triangle, RandomGenerator & generator)
{
    for (size_t attempt = 0; attempt < max_attempts; ++attempt)
    {
        /// A point of the parallelogram on the sides `ab` and `ac`; its half behind `bc` is reflected into the triangle.
        /// The numbers are multiples of 2^-53, so the differences are exact, and the three weights are not negative.
        Float64 u = generator.nextFraction();
        Float64 v = generator.nextFraction();
        if (v > 1 - u)
        {
            u = 1 - u;
            v = 1 - v;
        }
        const Float64 w = (1 - u) - v;

        /// The weighted sum of the vertices and not `a + u * (b - a) + v * (c - a)`: the differences of the coordinates
        /// can overflow.
        const Point point(
            w * triangle.a.x + u * triangle.b.x + v * triangle.c.x,
            w * triangle.a.y + u * triangle.b.y + v * triangle.c.y);

        if (sideExact(triangle.a, triangle.b, point) * triangle.side >= 0
            && sideExact(triangle.b, triangle.c, point) * triangle.side >= 0
            && sideExact(triangle.c, triangle.a, point) * triangle.side >= 0)
            return point;
    }
    return triangle.a;
}

}

bool generatePoints(const GeometryView & polygon, Int64 point_count, UInt64 seed, Geometry & result)
{
    result.clear(GeometryType::MultiPoint);

    /// The order of the checks is the one of PostGIS.
    if (point_count < 0)
        return false;
    if (polygon.dimension != Dimension::Areal)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Random points can be generated only in a Polygon or a MultiPolygon");
    if (point_count == 0 || isEmpty(polygon))
        return false;
    if (point_count > max_random_points)
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
            "Too many random points to generate in one polygon: {}, the maximum is {}", point_count, max_random_points);

    /// The polygons that have an area.
    Vector<Part> rings;
    rings.reserve(polygon.parts.size());
    bool is_polygon_taken = false;
    for (const Part & part : polygon.parts)
    {
        checkInterrupt();
        if (part.starts_polygon)
            is_polygon_taken = hasArea(part.points());
        if (is_polygon_taken && part.size != 0)
            rings.push_back(part);
    }
    if (rings.empty())
    {
        if (polygon.type == GeometryType::MultiPolygon)
            return false;
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Random points cannot be generated in a polygon without area");
    }

    /// Any triangles that cover the polygons will do, so the cheaper triangulation is taken.
    /// For a polygon that is not valid it throws the exception `BAD_ARGUMENTS` or returns triangles that overlap;
    /// they are used as they are, see the header.
    Vector<Point> vertices;
    Vector<UInt32> triangle_vertex_indexes;
    triangulatePolygonAny(
        GeometryView{Dimension::Areal, std::span<const Part>(rings.data(), rings.size()), GeometryType::MultiPolygon},
        vertices,
        triangle_vertex_indexes);

    /// The coordinates are divided by a power of two for the areas, so that the products do not overflow
    /// (the areas are only compared with one another).
    Float64 max_coordinate = 0;
    forEachWithInterrupt(vertices, [&](const Point & vertex)
    {
        max_coordinate = std::max({max_coordinate, std::abs(vertex.x), std::abs(vertex.y)});
    });
    int exponent = 0;
    std::frexp(max_coordinate, &exponent);
    const Float64 scale = std::ldexp(1.0, -exponent);

    Vector<Triangle> triangles;
    Vector<Float64> weights;
    triangles.reserve(triangle_vertex_indexes.size() / 3);
    weights.reserve(triangle_vertex_indexes.size() / 3);
    Float64 total = 0;
    for (size_t i = 0; i + 2 < triangle_vertex_indexes.size(); i += 3)
    {
        checkInterruptAtStep(i / 3);
        Triangle triangle;
        triangle.a = vertices[triangle_vertex_indexes[i]];
        triangle.b = vertices[triangle_vertex_indexes[i + 1]];
        triangle.c = vertices[triangle_vertex_indexes[i + 2]];
        triangle.side = sideExact(triangle.a, triangle.b, triangle.c);

        /// A triangle without area gets no points.
        if (triangle.side == 0)
            continue;

        const Float64 ax = triangle.a.x * scale;
        const Float64 ay = triangle.a.y * scale;
        Float64 weight = std::abs(
            (triangle.b.x * scale - ax) * (triangle.c.y * scale - ay) - (triangle.c.x * scale - ax) * (triangle.b.y * scale - ay));

        /// The two products can be equal after rounding for a triangle that is a few units of the last place wide,
        /// and which of its vertices is the first one decides it. The triangle has an area, and it can be the only
        /// one of the polygon, so its weight is taken from the exact predicate, which ends with a number that is
        /// not zero.
        if (weight == 0)
            weight = std::abs(sideExactAdaptive(triangle.a, triangle.b, triangle.c)) * scale * scale;

        /// Nothing is left of the area if the triangle is too small against the largest coordinate to have a share
        /// of the points; it is not a number if the coordinates are not in the range where the predicates are exact.
        if (!(weight > 0) || !std::isfinite(weight))
            continue;
        triangles.push_back(triangle);
        weights.push_back(weight);
        total += weight;
    }
    /// No triangle with an area: the rings are not on one line, but they go there and back along the same lines.
    if (triangles.empty())
    {
        if (polygon.type == GeometryType::MultiPolygon)
            return false;
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Random points cannot be generated in a polygon without area");
    }

    AliasTable table;
    table.build(weights, total);

    RandomGenerator generator(seed);
    for (Int64 i = 0; i < point_count; ++i)
    {
        checkInterrupt();
        result.add(choosePoint(triangles[table.choose(generator)], generator));
    }
    return true;
}

bool generatePointsSeeded(const GeometryView & polygon, Int64 point_count, Int64 seed, Geometry & result)
{
    /// The order of the checks is the one of PostGIS.
    if (point_count < 0)
    {
        result.clear(GeometryType::MultiPoint);
        return false;
    }
    if (seed <= 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The seed must be greater than zero, got {}", seed);
    return generatePoints(polygon, point_count, static_cast<UInt64>(seed), result);
}

}
