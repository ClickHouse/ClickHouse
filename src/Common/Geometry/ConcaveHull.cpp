#include <Common/Geometry/ConcaveHull.h>

#include <Common/Exception.h>
#include <Common/Geometry/ConcaveHullOfPolygons.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/Predicates.h>
#include <Common/Geometry/Triangulation.h>

#include <algorithm>
#include <cmath>

/// ClickHouse is compiled with `-ffp-contract=off`; this keeps the code correct with the default setting of the compiler as well.
#pragma STDC FP_CONTRACT OFF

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

/// In the neighbours of a triangle of the Delaunay triangulation: the edge is on the border.
constexpr UInt32 no_neighbour = DelaunayTriangulation::no_triangle;

Float64 distance(const Point & a, const Point & b)
{
    const Float64 dx = a.x - b.x;
    const Float64 dy = a.y - b.y;
    return std::sqrt(dx * dx + dy * dy);
}

/// The triangles that the hull is made of, with the links between the neighbours: `Tri` and `HullTri` of JTS as arrays.
/// A triangle is clockwise; its edge `i` is from its vertex `i` to the next one, and `adjacent[3 * triangle + i]` is
/// the triangle on the other side of that edge, if there is one. A triangle that is removed has no neighbours.
struct HullTriangles
{
    const Vector<Point> & sites;
    Vector<UInt32> vertices;
    Vector<UInt32> adjacent;
    /// The measure of a triangle that decides the order of the removal: the length of its longest edge at first,
    /// the length of its border edges once it is in a queue.
    Vector<Float64> sizes;
    Vector<UInt8> is_removed;

    explicit HullTriangles(const DelaunayTriangulation & triangulation)
        : sites(triangulation.sites)
    {
        const size_t count = triangulation.triangleCount();
        vertices.resize(3 * count);
        adjacent.resize(3 * count);
        sizes.resize(count);
        assignWithInterrupt(is_removed, count, 0);
        for (size_t triangle = 0; triangle < count; ++triangle)
        {
            checkInterruptAtStep(triangle);
            /// The triangles of the triangulation are counterclockwise: the last two vertices change places,
            /// and so do the edges 0 and 2.
            const UInt32 * source = &triangulation.triangles[3 * triangle];
            const UInt32 * source_neighbours = &triangulation.neighbours[3 * triangle];
            vertices[3 * triangle] = source[0];
            vertices[3 * triangle + 1] = source[2];
            vertices[3 * triangle + 2] = source[1];
            adjacent[3 * triangle] = source_neighbours[2];
            adjacent[3 * triangle + 1] = source_neighbours[1];
            adjacent[3 * triangle + 2] = source_neighbours[0];
            sizes[triangle] = std::max({edgeLength(triangle, 0), edgeLength(triangle, 1), edgeLength(triangle, 2)});
        }
    }

    [[nodiscard]] size_t count() const { return sizes.size(); }

    static size_t next(size_t index) { return index == 2 ? 0 : index + 1; }
    static size_t previous(size_t index) { return index == 0 ? 2 : index - 1; }

    [[nodiscard]] const Point & point(size_t triangle, size_t index) const { return sites[vertices[3 * triangle + index]]; }
    [[nodiscard]] UInt32 adjacentOf(size_t triangle, size_t index) const { return adjacent[3 * triangle + index]; }
    [[nodiscard]] bool isBoundary(size_t triangle, size_t index) const { return adjacentOf(triangle, index) == no_neighbour; }

    [[nodiscard]] size_t adjacentCount(size_t triangle) const
    {
        return size_t(!isBoundary(triangle, 0)) + size_t(!isBoundary(triangle, 1)) + size_t(!isBoundary(triangle, 2));
    }

    [[nodiscard]] bool isBorder(size_t triangle) const
    {
        return isBoundary(triangle, 0) || isBoundary(triangle, 1) || isBoundary(triangle, 2);
    }

    /// The index of the edge of `triangle` that `neighbour` is on the other side of.
    [[nodiscard]] size_t indexOf(size_t triangle, size_t neighbour) const
    {
        for (size_t index = 0; index < 3; ++index)
            if (adjacentOf(triangle, index) == neighbour)
                return index;
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot build the concave hull: the triangulation is not consistent");
    }

    [[nodiscard]] Float64 edgeLength(size_t triangle, size_t index) const
    {
        return distance(point(triangle, index), point(triangle, next(index)));
    }

    [[nodiscard]] Float64 boundaryLength(size_t triangle) const
    {
        Float64 length = 0;
        for (size_t index = 0; index < 3; ++index)
            if (isBoundary(triangle, index))
                length += edgeLength(triangle, index);
        return length;
    }

    [[nodiscard]] Float64 area(size_t triangle) const
    {
        const Point & a = point(triangle, 0);
        const Point & b = point(triangle, 1);
        const Point & c = point(triangle, 2);
        return std::abs(((c.x - a.x) * (b.y - a.y) - (b.x - a.x) * (c.y - a.y)) / 2);
    }

    /// The vertex is surrounded by triangles (it is not on the border of the triangulation or of a hole).
    [[nodiscard]] bool isInteriorVertex(size_t triangle, size_t index) const
    {
        size_t current = triangle;
        size_t current_index = index;
        /// Every step is another triangle around the vertex.
        for (size_t steps = 0; steps <= count(); ++steps)
        {
            const UInt32 neighbour = adjacentOf(current, current_index);
            if (neighbour == no_neighbour)
                return false;
            current_index = next(indexOf(neighbour, current));
            current = neighbour;
            if (current == triangle)
                return true;
        }
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot build the concave hull: the triangulation is not consistent");
    }

    /// The vertex is on the border, but neither of the two edges of the triangle at it is.
    [[nodiscard]] bool hasBoundaryTouch(size_t triangle) const
    {
        for (size_t index = 0; index < 3; ++index)
            if (!isBoundary(triangle, index) && !isBoundary(triangle, previous(index)) && !isInteriorVertex(triangle, index))
                return true;
        return false;
    }

    /// A triangle with one border edge is the only link between the triangles on its two other sides
    /// if the vertex opposite to the border edge is on the border too.
    [[nodiscard]] bool isConnecting(size_t triangle) const
    {
        size_t index = 0;
        if (!isBoundary(triangle, 0) && !isBoundary(triangle, 1))
            index = 1;
        else if (!isBoundary(triangle, 1) && !isBoundary(triangle, 2))
            index = 2;
        return !isInteriorVertex(triangle, index);
    }

    void remove(size_t triangle)
    {
        for (size_t index = 0; index < 3; ++index)
        {
            const UInt32 neighbour = adjacentOf(triangle, index);
            if (neighbour == no_neighbour)
                continue;
            adjacent[3 * neighbour + indexOf(neighbour, triangle)] = no_neighbour;
            adjacent[3 * triangle + index] = no_neighbour;
        }
        is_removed[triangle] = 1;
    }

    /// The triangle `a` is removed before the triangle `b`: it is larger, or as large with a larger area.
    [[nodiscard]] bool isBefore(UInt32 a, UInt32 b) const
    {
        if (sizes[a] == sizes[b])
            return area(a) > area(b);
        return sizes[a] > sizes[b];
    }
};

/// The queue of the triangles in the order of their removal: a binary heap. It is written here (not `std::push_heap`)
/// so that the order of the triangles that are equal for `isBefore` is the same with every standard library.
/// With this heap the hulls of grids, where most triangles are equal, are the ones of PostGIS.
class TriangleQueue
{
public:
    explicit TriangleQueue(const HullTriangles & triangles_) : triangles(triangles_) {}

    [[nodiscard]] bool empty() const { return heap.empty(); }

    void push(UInt32 triangle)
    {
        size_t hole = heap.size();
        heap.push_back(triangle);
        while (hole > 0)
        {
            const size_t parent = (hole - 1) / 2;
            if (!triangles.isBefore(triangle, heap[parent]))
                break;
            heap[hole] = heap[parent];
            hole = parent;
        }
        heap[hole] = triangle;
    }

    UInt32 pop()
    {
        const UInt32 top = heap.front();
        const UInt32 last = heap.back();
        heap.pop_back();
        const size_t size = heap.size();
        if (size == 0)
            return top;

        /// The hole goes down to a leaf along the children that are first, then the last element goes up from there.
        size_t hole = 0;
        while (true)
        {
            size_t child = 2 * hole + 1;
            if (child >= size)
                break;
            if (child + 1 < size && !triangles.isBefore(heap[child], heap[child + 1]))
                ++child;
            heap[hole] = heap[child];
            hole = child;
        }
        while (hole > 0)
        {
            const size_t parent = (hole - 1) / 2;
            if (!triangles.isBefore(last, heap[parent]))
                break;
            heap[hole] = heap[parent];
            hole = parent;
        }
        heap[hole] = last;
        return top;
    }

private:
    const HullTriangles & triangles;
    Vector<UInt32> heap;
};

/// The length that an edge of the hull must be shorter than.
Float64 targetEdgeLength(const HullTriangles & triangles, Float64 ratio)
{
    if (ratio == 0)
        return 0;
    Float64 longest = -1;
    Float64 shortest = -1;
    for (size_t triangle = 0; triangle < triangles.count(); ++triangle)
    {
        checkInterruptAtStep(triangle);
        for (size_t index = 0; index < 3; ++index)
        {
            const Float64 length = triangles.edgeLength(triangle, index);
            longest = std::max(longest, length);
            if (shortest < 0 || length < shortest)
                shortest = length;
        }
    }
    /// With the ratio 1 every edge is kept.
    if (ratio == 1)
        return 2 * longest;
    return ratio * (longest - shortest) + shortest;
}

/// A triangle whose removal has opened one of its edges to the border.
void addBorderTriangle(HullTriangles & triangles, UInt32 triangle, TriangleQueue & queue)
{
    if (triangle == no_neighbour || triangles.adjacentCount(triangle) != 2)
        return;
    triangles.sizes[triangle] = triangles.boundaryLength(triangle);
    queue.push(triangle);
}

void removeAndAddNeighbours(HullTriangles & triangles, UInt32 triangle, TriangleQueue & queue)
{
    const UInt32 neighbours[3] = {triangles.adjacentOf(triangle, 0), triangles.adjacentOf(triangle, 1), triangles.adjacentOf(triangle, 2)};
    triangles.remove(triangle);
    for (const UInt32 neighbour : neighbours)
        addBorderTriangle(triangles, neighbour, queue);
}

/// Erodes the border: the triangle with the longest border edge first, while it is not shorter than the target.
void erodeBorder(HullTriangles & triangles, Float64 target_length)
{
    TriangleQueue queue(triangles);
    for (size_t triangle = 0; triangle < triangles.count(); ++triangle)
    {
        checkInterruptAtStep(triangle);
        addBorderTriangle(triangles, static_cast<UInt32>(triangle), queue);
    }

    while (!queue.empty())
    {
        checkInterrupt();
        const UInt32 triangle = queue.pop();
        if (triangles.sizes[triangle] < target_length)
            break;
        /// It must have exactly one border edge (otherwise a vertex would be left out)
        /// and must not be the only link between two parts of the hull.
        if (triangles.adjacentCount(triangle) == 2 && !triangles.isConnecting(triangle))
            removeAndAddNeighbours(triangles, triangle, queue);
    }
}

/// Erodes the holes: every hole starts from a triangle inside that is not smaller than the target and touches
/// neither the border nor another hole, the largest ones first.
void erodeHoles(HullTriangles & triangles, Float64 target_length)
{
    Vector<UInt32> candidates;
    for (size_t triangle = 0; triangle < triangles.count(); ++triangle)
    {
        checkInterruptAtStep(triangle);
        if (triangles.is_removed[triangle] || triangles.sizes[triangle] < target_length)
            continue;
        if (!triangles.isBorder(triangle) && !triangles.hasBoundaryTouch(triangle))
            candidates.push_back(static_cast<UInt32>(triangle));
    }
    /// The smallest ones first: JTS starts the holes from the largest triangles, but PostGIS (GEOS) from the smallest.
    /// The triangles that are equal stay in the order of their numbers, which is the order they are in now:
    /// it is what a stable sort does, and the sort can look at the query.
    interruptibleSort(candidates.begin(), candidates.end(), [&](UInt32 a, UInt32 b)
    {
        if (triangles.isBefore(b, a))
            return true;
        if (triangles.isBefore(a, b))
            return false;
        return a < b;
    });

    for (const UInt32 start : candidates)
    {
        checkInterrupt();
        if (triangles.is_removed[start] || triangles.isBorder(start) || triangles.hasBoundaryTouch(start))
            continue;

        TriangleQueue queue(triangles);
        queue.push(start);
        while (!queue.empty())
        {
            checkInterrupt();
            const UInt32 triangle = queue.pop();
            if (triangle != start && triangles.sizes[triangle] < target_length)
                break;
            if (triangle == start || (triangles.adjacentCount(triangle) == 2 && !triangles.hasBoundaryTouch(triangle)))
                removeAndAddNeighbours(triangles, triangle, queue);
        }
    }
}

void addPointOnce(Geometry & result, size_t part_begin, const Point & point)
{
    if (result.points.size() == part_begin || !(result.points.back() == point))
        result.add(point);
}

/// The border of the triangles as a ring, clockwise: `HullTriangulation.traceBoundary` of JTS. There are at least two
/// triangles, they are connected by edges and have no holes, so every triangle has an edge that is not on the border.
void traceBoundary(const HullTriangles & triangles, Geometry & result)
{
    size_t start = triangles.count();
    for (size_t triangle = 0; triangle < triangles.count(); ++triangle)
    {
        checkInterruptAtStep(triangle);
        if (!triangles.is_removed[triangle] && triangles.isBorder(triangle))
        {
            start = triangle;
            break;
        }
    }
    if (start == triangles.count())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot build the concave hull: the triangulation is not consistent");

    const size_t part_begin = result.points.size();
    size_t triangle = start;
    /// Every step is another triangle of the border, and every step inside it is another triangle around a vertex.
    const size_t max_steps = 3 * triangles.count() + 3;
    size_t steps = 0;
    auto check_steps = [&]
    {
        checkInterrupt();
        ++steps;
        if (steps > max_steps)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot build the concave hull: the triangulation is not consistent");
    };

    auto first_boundary = [&](size_t t)
    {
        for (size_t index = 0; index < 3; ++index)
            if (triangles.isBoundary(t, index))
                return index;
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot build the concave hull: the triangulation is not consistent");
    };

    do
    {
        check_steps();
        /// The first of the border edges of the triangle in the direction of the ring.
        size_t boundary_index = first_boundary(triangle);
        if (triangles.isBoundary(triangle, HullTriangles::previous(boundary_index)))
            boundary_index = HullTriangles::previous(boundary_index);
        addPointOnce(result, part_begin, triangles.point(triangle, boundary_index));
        const size_t next_index = HullTriangles::next(boundary_index);
        if (triangles.isBoundary(triangle, next_index))
            addPointOnce(result, part_begin, triangles.point(triangle, next_index));

        /// The next triangle of the border: around the end of the last border edge of this one.
        size_t last_boundary = first_boundary(triangle);
        if (triangles.isBoundary(triangle, HullTriangles::next(last_boundary)))
            last_boundary = HullTriangles::next(last_boundary);
        size_t index = HullTriangles::next(last_boundary);
        do
        {
            check_steps();
            const UInt32 neighbour = triangles.adjacentOf(triangle, index);
            if (neighbour == no_neighbour)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot build the concave hull: the triangulation is not consistent");
            index = HullTriangles::next(triangles.indexOf(neighbour, triangle));
            triangle = neighbour;
        } while (!triangles.isBoundary(triangle, index));
    } while (triangle != start);

    addPointOnce(result, part_begin, result.points[part_begin]);
    result.endPart();
}

/// The border of the triangles as a polygon with holes, as the union of the triangles in GEOS (the overlay of JTS)
/// gives it. The union is built from the chains of the border edges of every triangle, in the order of the triangles;
/// a ring of the result starts with the first of its chains, and the holes are in the order of their first chains.
/// The edges of a clockwise triangle that are on the border go clockwise along the exterior ring and counterclockwise
/// along a hole, as the rings of the result do.
void writeBoundaryRings(const HullTriangles & triangles, Geometry & result)
{
    const size_t count = triangles.count();
    /// The border edge that starts in a vertex is found by walking around the vertex from the edge that ends in it.
    auto next_boundary_edge = [&](size_t & triangle, size_t & index)
    {
        /// The edge `index` of `triangle` ends in the vertex `next(index)`; the edge after it in the triangle starts
        /// there. If that one is not on the border, go to the neighbour across it, where the same vertex is the end
        /// of the shared edge.
        size_t current = triangle;
        size_t current_index = HullTriangles::next(index);
        for (size_t steps = 0; steps <= count; ++steps)
        {
            if (triangles.isBoundary(current, current_index))
            {
                triangle = current;
                index = current_index;
                return;
            }
            const UInt32 neighbour = triangles.adjacentOf(current, current_index);
            current_index = HullTriangles::next(triangles.indexOf(neighbour, current));
            current = neighbour;
        }
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot build the concave hull: the triangulation is not consistent");
    };

    /// The rings in the order of their first border edges.
    Vector<UInt8> is_visited(3 * count, 0);
    struct RingRange
    {
        size_t begin;
        size_t end;
    };
    Vector<RingRange> rings;
    Vector<Point> points;
    for (size_t first = 0; first < count; ++first)
    {
        checkInterruptAtStep(first);
        if (triangles.is_removed[first])
            continue;
        for (size_t first_index = 0; first_index < 3; ++first_index)
        {
            if (!triangles.isBoundary(first, first_index) || is_visited[3 * first + first_index])
                continue;

            const size_t begin = points.size();
            size_t triangle = first;
            size_t index = first_index;
            do
            {
                checkInterrupt();
                is_visited[3 * triangle + index] = 1;
                points.push_back(triangles.point(triangle, index));
                next_boundary_edge(triangle, index);
            } while (!is_visited[3 * triangle + index]);
            points.push_back(points[begin]);
            rings.push_back(RingRange{begin, points.size()});
        }
    }

    /// The exterior ring is the clockwise one. The direction of a ring is the direction of its turn in its lowest
    /// leftmost vertex, which is exact (the sign of the area calculated in floating point is not, for thin rings).
    auto is_clockwise = [&](const RingRange & ring)
    {
        const size_t size = ring.end - ring.begin - 1;
        size_t lowest = 0;
        for (size_t i = 1; i < size; ++i)
        {
            checkInterruptAtStep(i);
            const Point & candidate = points[ring.begin + i];
            const Point & current = points[ring.begin + lowest];
            if (candidate.y < current.y || (candidate.y == current.y && candidate.x < current.x))
                lowest = i;
        }
        const Point & before = points[ring.begin + (lowest == 0 ? size - 1 : lowest - 1)];
        const Point & after = points[ring.begin + (lowest + 1 == size ? 0 : lowest + 1)];
        return sideExact(before, points[ring.begin + lowest], after) < 0;
    };

    size_t exterior = rings.size();
    for (size_t i = 0; i < rings.size(); ++i)
    {
        checkInterrupt();
        if (is_clockwise(rings[i]))
        {
            if (exterior != rings.size())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot build the concave hull: the triangulation is not consistent");
            exterior = i;
        }
    }
    if (exterior == rings.size())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot build the concave hull: the triangulation is not consistent");

    auto write_ring = [&](const RingRange & ring)
    {
        checkInterrupt();
        result.addPart(PointsView(points.data() + ring.begin, ring.end - ring.begin));
    };
    write_ring(rings[exterior]);
    for (size_t i = 0; i < rings.size(); ++i)
        if (i != exterior)
            write_ring(rings[i]);
}

void concaveHullOfPoints(const GeometryView & geometry, Float64 ratio, bool allow_holes, Geometry & result)
{
    if (isEmpty(geometry))
    {
        result.clear(GeometryType::Polygon);
        return;
    }

    DelaunayTriangulation triangulation;
    delaunayTriangulation(geometry, 0, triangulation);
    const Vector<Point> & sites = triangulation.sites;

    if (triangulation.triangleCount() == 0)
    {
        /// The convex hull of points on one line, as GEOS returns it.
        if (sites.size() == 1)
        {
            result.clear(GeometryType::Point);
            result.add(sites.front());
            return;
        }
        result.clear(GeometryType::LineString);
        if (sites.size() == 2)
        {
            /// In the order of the input.
            Point first = sites.front();
            for (const Part & part : geometry.parts)
            {
                if (part.size != 0)
                {
                    first = part.data[0];
                    break;
                }
            }
            result.add(first);
            result.add(first == sites.front() ? sites.back() : sites.front());
        }
        else
        {
            /// From the lowest end (the left one if the line is horizontal).
            const Point & a = sites.front();
            const Point & b = sites.back();
            const bool a_is_first = a.y < b.y || (a.y == b.y && a.x < b.x);
            result.add(a_is_first ? a : b);
            result.add(a_is_first ? b : a);
        }
        return;
    }

    result.clear(GeometryType::Polygon);
    HullTriangles triangles(triangulation);
    const Float64 target_length = targetEdgeLength(triangles, ratio);
    erodeBorder(triangles, target_length);
    if (allow_holes)
        erodeHoles(triangles, target_length);

    size_t left = 0;
    size_t last = 0;
    for (size_t triangle = 0; triangle < triangles.count(); ++triangle)
    {
        checkInterruptAtStep(triangle);
        if (!triangles.is_removed[triangle])
        {
            ++left;
            last = triangle;
        }
    }
    if (left == 1)
    {
        for (size_t index = 0; index < 3; ++index)
            result.add(triangles.point(last, index));
        result.add(triangles.point(last, 0));
        result.endPart();
    }
    else if (allow_holes)
        writeBoundaryRings(triangles, result);
    else
        traceBoundary(triangles, result);
}

bool isAreal(GeometryType type)
{
    return type == GeometryType::Polygon || type == GeometryType::MultiPolygon || type == GeometryType::Ring;
}

}

void concaveHull(const GeometryView & geometry, Float64 ratio, bool allow_holes, Geometry & result)
{
    /// A NaN passes, as in PostGIS: no edge is shorter than a NaN, so it works as 0.
    if (ratio < 0 || ratio > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The ratio of the concave hull must be in the range [0, 1], got {}", ratio);

    /// For polygons too, PostGIS returns the same for a NaN as for 0.
    if (isAreal(geometry.type) && !isEmpty(geometry))
    {
        concaveHullOfPolygons(geometry, std::isnan(ratio) ? 0 : ratio, allow_holes, result);
        /// The hull of a `Ring` is a `Polygon`, as the hull of the other geometries.
        if (result.type == GeometryType::Ring)
            result.ringToPolygon();
    }
    else
    {
        concaveHullOfPoints(geometry, ratio, allow_holes, result);
    }
}

void concaveHull(const GeometryView & geometry, Float64 ratio, Geometry & result)
{
    concaveHull(geometry, ratio, false, result);
}

}

}
