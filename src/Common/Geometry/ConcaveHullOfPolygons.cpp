#include <Common/Geometry/ConcaveHullOfPolygons.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/PolygonTriangulation.h>
#include <Common/Geometry/Predicates.h>

#include <algorithm>
#include <cmath>
#include <limits>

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

constexpr UInt32 none = PolygonTriangulation::no_triangle;

/// The arrays of the hull have an element for every polygon, triangle or edge, and there can be tens of millions
/// of them: to fill such an array is a pass over hundreds of megabytes. So it is filled in steps, with a look
/// at the query between them.
constexpr size_t fill_step = 64 * interrupt_period;

/// `array.assign(count, value)`.
template <typename T>
void assignInSteps(Vector<T> & array, size_t count, const T & value)
{
    array.clear();
    array.reserve(count);
    while (array.size() < count)
    {
        const size_t step = std::min(count - array.size(), fill_step);
        array.resize(array.size() + step, value);
        checkInterruptAfterPass(step);
    }
}

/// The numbers from zero to `count`, as `std::iota` fills them.
void assignNumbers(Vector<UInt32> & array, size_t count)
{
    assignInSteps(array, count, UInt32(0));
    forEachIndexWithInterrupt(0, count, [&](size_t i) { array[i] = static_cast<UInt32>(i); });
}

/// The order of points: by `x`, then by `y`.
bool lessXY(const Point & a, const Point & b)
{
    return a.x < b.x || (a.x == b.x && a.y < b.y);
}

/// The number of the points of a ring without the closing one.
size_t openSize(PointsView ring)
{
    return ring.size() > 1 && ring.front() == ring.back() ? ring.size() - 1 : ring.size();
}

/// The area of a ring, positive for a clockwise one, by the formula of `Area.ofRingSigned` of JTS. It is used only
/// to tell whether the polygons have any area, and this formula gives zero for the same flat rings as PostGIS does
/// in the experiments.
Float64 ringAreaSigned(PointsView ring)
{
    const size_t size = openSize(ring);
    if (size < 3)
        return 0;
    const Float64 x0 = ring[0].x;
    Float64 sum = 0;
    forEachIndexWithInterrupt(1, size, [&](size_t i)
    {
        sum += (ring[i].x - x0) * (ring[i - 1].y - ring[i + 1 == size ? 0 : i + 1].y);
    });
    return sum / 2;
}

/// 1 if the ring is clockwise, -1 if it is counterclockwise: the turn at its lowest leftmost point, which is a convex
/// corner of a ring that does not cross itself. 0 if the ring has no corner there (it is not valid).
int ringOrientation(PointsView ring)
{
    const size_t size = openSize(ring);
    if (size < 3)
        return 0;

    size_t lowest = 0;
    forEachIndexWithInterrupt(1, size, [&](size_t i)
    {
        if (lessXY(ring[i], ring[lowest]))
            lowest = i;
    });

    /// The nearest different points before it and after it. A ring can have millions of equal points.
    size_t previous = lowest;
    size_t next = lowest;
    for (size_t step = 1; step < size; ++step)
    {
        checkInterruptAtStep(step);
        const size_t i = (lowest + size - step) % size;
        if (!(ring[i] == ring[lowest]))
        {
            previous = i;
            break;
        }
    }
    for (size_t step = 1; step < size; ++step)
    {
        checkInterruptAtStep(step);
        const size_t i = (lowest + step) % size;
        if (!(ring[i] == ring[lowest]))
        {
            next = i;
            break;
        }
    }
    if (previous == lowest)
        return 0;

    return -sideExact(ring[previous], ring[lowest], ring[next]);
}

/// The point is inside the ring or on it.
bool ringCovers(PointsView ring, const Point & p)
{
    const size_t size = openSize(ring);
    bool inside = false;
    for (size_t i = 0; i < size; ++i)
    {
        /// The caller counts the points of the ring, but a ring of millions of points is a long loop by itself.
        checkInterruptAtStep(i);
        const Point & a = ring[i];
        const Point & b = ring[i + 1 == size ? 0 : i + 1];
        if (a == p)
            return true;
        if (a.y == b.y)
        {
            if (p.y == a.y && p.x >= std::min(a.x, b.x) && p.x <= std::max(a.x, b.x))
                return true;
            continue;
        }
        /// The segment crosses the horizontal line of the point: is the crossing on the right of the point?
        if ((a.y > p.y) != (b.y > p.y))
        {
            const int side = sideExact(a, b, p);
            if (side == 0)
                return true;
            if ((side > 0) == (b.y > a.y))
                inside = !inside;
        }
    }
    return inside;
}

/// The direction from `v` to `w` by its angle counterclockwise from the direction from `v` to `u`:
/// 0 - less than a half turn, 1 - a half turn, 2 - more than that, 3 - a full turn (the same direction).
int angleClass(const Point & v, const Point & u, const Point & w)
{
    const int side = sideExact(v, u, w);
    if (side > 0)
        return 0;
    if (side < 0)
        return 2;
    /// On one line with `u`: on the same side of `v` or not.
    const bool is_same_side = u.x != v.x ? (w.x > v.x) == (u.x > v.x) : (w.y > v.y) == (u.y > v.y);
    return is_same_side ? 3 : 1;
}

/// The direction from `v` to `w1` is met before the direction to `w2` when turning counterclockwise from the direction to `u`.
bool isAngleBefore(const Point & v, const Point & u, const Point & w1, const Point & w2)
{
    const int class1 = angleClass(v, u, w1);
    const int class2 = angleClass(v, u, w2);
    if (class1 != class2)
        return class1 < class2;
    if (class1 == 0 || class1 == 2)
        return sideExact(v, w1, w2) > 0;
    return false;
}

/// For intervals `[min, max]` in the order of `min`: finds the intervals among the first `count` ones whose `max`
/// is not less than a value. A binary tree of the maxima.
class MaxTree
{
public:
    void build(const Vector<Float64> & maxima)
    {
        leaf_count = 1;
        while (leaf_count < maxima.size())
            leaf_count *= 2;
        assignInSteps(tree, 2 * leaf_count, -std::numeric_limits<Float64>::infinity());
        forEachIndexWithInterrupt(0, maxima.size(), [&](size_t i) { tree[leaf_count + i] = maxima[i]; });
        for (size_t node = leaf_count - 1; node >= 1; --node)
        {
            checkInterruptAtStep(node);
            tree[node] = std::max(tree[2 * node], tree[2 * node + 1]);
        }
    }

    /// Calls `f(index)` for the found intervals until it returns true; returns whether it did.
    template <typename F>
    bool find(Float64 value, size_t count, F && f) const
    {
        return visit(1, 0, leaf_count, value, count, f);
    }

private:
    size_t leaf_count = 1;
    Vector<Float64> tree;

    /// The depth is the logarithm of the number of intervals.
    template <typename F>
    bool visit(size_t node, size_t begin, size_t width, Float64 value, size_t count, F & f) const
    {
        if (begin >= count || !(tree[node] >= value))
            return false;
        /// All the intervals can have the value inside: the polygons of one column of a grid.
        checkInterrupt();
        if (width == 1)
            return f(begin);
        return visit(2 * node, begin, width / 2, value, count, f) || visit(2 * node + 1, begin + width / 2, width / 2, value, count, f);
    }
};

class PolygonsHull
{
public:
    PolygonsHull(const GeometryView & geometry_, Float64 length_ratio_, bool allow_holes_)
        : geometry(geometry_), length_ratio(length_ratio_), allow_holes(allow_holes_)
    {
    }

    void build(Geometry & result)
    {
        result.clear(GeometryType::Polygon);
        if (geometry.dimension != Dimension::Areal || !findElements())
            return;

        findOuterShells();
        triangulateFrame();
        const Float64 target_length = targetLength();
        removeFrameTriangles();
        removeBorderTriangles(target_length);
        if (allow_holes)
            removeHoleTriangles(target_length);

        /// Nothing is filled: PostGIS returns the geometry as it is.
        const bool is_filled = std::find(alive.begin(), alive.end(), 1) != alive.end();
        checkInterruptAfterPass(alive.size());
        if (!is_filled)
        {
            result.assign(geometry);
            return;
        }

        collectEdges();
        linkEdges();
        traceRings();
        buildResult(result);
    }

private:
    const GeometryView & geometry;
    const Float64 length_ratio;
    const bool allow_holes;

    /// A polygon of the geometry: its rings are the parts `[begin, end)`.
    struct Element
    {
        size_t begin;
        size_t end;
    };
    Vector<Element> elements;
    Box bounds;

    /// The exterior rings of the polygons that are not inside a hole of another polygon, as the indexes of the polygons.
    Vector<UInt32> outer_shells;
    Point frame_corners[4];

    /// The triangulation of the frame around the polygons. The neighbours are cut off as the triangles are removed.
    Vector<Point> vertices;
    Vector<UInt32> indexes;
    Vector<UInt32> neighbors;
    UInt32 corner_vertices[4] = {none, none, none, none};
    Vector<UInt8> is_frame;
    /// The triangle is a part of the fill.
    Vector<UInt8> alive;
    /// The edges of a triangle that are on the rings of the polygons, as bits.
    Vector<UInt8> ring_edges;

    /// The triangles that got an edge to the outside and wait to be looked at, and the first such edge of every triangle.
    static constexpr UInt8 no_edge = 3;
    Vector<UInt32> border_stack;
    Vector<UInt8> border_edge;

    /// A piece of a boundary: the interior is on its right. `element` is what it bounds: a polygon, or a triangle of
    /// the fill (after the polygons).
    struct Edge
    {
        Point from;
        Point to;
        UInt32 element;
        /// An edge of a triangle of the fill that is on a ring of a polygon.
        bool is_ring_edge;
    };
    Vector<Edge> edges;
    Vector<UInt32> order;
    /// The polygons and the triangles that are connected by a common edge are one face of the result: a forest of them.
    Vector<UInt32> parent;

    /// The edges that are on the boundary of the result, in the order of `edges`; they are known by their place here.
    Vector<UInt32> live;
    /// The same, sorted by the point where an edge starts. A vertex is known by the first place of its edges here.
    Vector<UInt32> by_from;
    Vector<UInt32> group_end;
    Vector<UInt32> from_group;
    Vector<UInt32> to_group;

    Vector<UInt8> used;
    Vector<UInt32> stack;
    Vector<UInt32> stack_position;

    struct Ring
    {
        size_t begin;
        size_t end;
        UInt32 face;
        bool is_shell;
    };
    Vector<Point> ring_points;
    Vector<Ring> rings;
    Vector<UInt32> shell_of_face;

    /// Finds the polygons. False if there is nothing to make a hull of.
    bool findElements()
    {
        const auto & parts = geometry.parts;
        Float64 area = 0;
        bool has_point = false;
        size_t begin = 0;
        while (begin < parts.size())
        {
            /// A geometry can have millions of polygons, and a polygon can have millions of holes.
            checkInterrupt();
            size_t end = begin + 1;
            while (end < parts.size() && !parts[end].starts_polygon)
                ++end;
            checkInterruptAfterPass(end - begin);

            if (parts[begin].size != 0)
            {
                elements.push_back(Element{begin, end});
                for (size_t i = begin; i < end; ++i)
                {
                    checkInterrupt();
                    const PointsView ring = parts[i].points();
                    for (size_t point_index = 0; point_index < ring.size(); ++point_index)
                    {
                        checkInterruptAtStep(point_index);
                        const Point & p = ring[point_index];
                        if (!(std::isfinite(p.x) && std::isfinite(p.y)))
                            throw Exception(
                                ErrorCodes::BAD_ARGUMENTS, "Cannot make a concave hull of polygons with a coordinate that is not finite");
                        if (!has_point)
                        {
                            bounds = Box(p, p);
                            has_point = true;
                        }
                        bounds.min_corner.x = std::min(bounds.min_corner.x, p.x);
                        bounds.min_corner.y = std::min(bounds.min_corner.y, p.y);
                        bounds.max_corner.x = std::max(bounds.max_corner.x, p.x);
                        bounds.max_corner.y = std::max(bounds.max_corner.y, p.y);
                    }
                    /// The points of a ring that is shorter than the period of the looks are counted here:
                    /// there can be thousands of rings of thousands of points.
                    checkInterruptAfterPass(ring.size());
                    const Float64 ring_area = std::abs(ringAreaSigned(ring));
                    area += i == begin ? ring_area : -ring_area;
                }
            }
            begin = end;
        }

        if (elements.size() > std::numeric_limits<UInt32>::max() / 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many polygons for a concave hull");

        /// PostGIS returns an empty polygon for polygons without area.
        return !elements.empty() && area != 0;
    }

    [[nodiscard]] PointsView shellOf(size_t element) const { return geometry.parts[elements[element].begin].points(); }

    /// As `OuterShellsExtracter` of JTS: from the largest box to the smallest one, an exterior ring is taken unless
    /// its first point is inside or on a ring that is already taken and whose box covers its box. (So a polygon
    /// in a bay of another polygon whose first point touches that polygon is not taken, and the fill covers it:
    /// PostGIS does the same.)
    void findOuterShells()
    {
        const size_t count = elements.size();

        Vector<Box> boxes;
        assignInSteps(boxes, count, Box());
        Vector<Float64> box_areas;
        assignInSteps(box_areas, count, Float64(0));
        for (size_t i = 0; i < count; ++i)
        {
            /// A polygon is a step.
            checkInterrupt();
            const PointsView ring = shellOf(i);
            Box box(ring[0], ring[0]);
            forEachWithInterrupt(ring, [&](const Point & p)
            {
                box.min_corner.x = std::min(box.min_corner.x, p.x);
                box.min_corner.y = std::min(box.min_corner.y, p.y);
                box.max_corner.x = std::max(box.max_corner.x, p.x);
                box.max_corner.y = std::max(box.max_corner.y, p.y);
            });
            boxes[i] = box;
            box_areas[i] = (box.max_corner.x - box.min_corner.x) * (box.max_corner.y - box.min_corner.y);
        }

        /// The numbers of the polygons are in the comparisons of both sorts, so no two polygons are equivalent
        /// and the order does not depend on how the sort is done.
        Vector<UInt32> by_area;
        assignNumbers(by_area, count);
        interruptibleSort(by_area.begin(), by_area.end(), [&](UInt32 a, UInt32 b)
        {
            if (box_areas[a] != box_areas[b])
                return box_areas[a] < box_areas[b];
            return a < b;
        });

        /// The rings whose boxes have a given `x` inside are found in the order of the left sides of the boxes.
        Vector<UInt32> by_min_x;
        assignNumbers(by_min_x, count);
        interruptibleSort(by_min_x.begin(), by_min_x.end(), [&](UInt32 a, UInt32 b)
        {
            if (boxes[a].min_corner.x != boxes[b].min_corner.x)
                return boxes[a].min_corner.x < boxes[b].min_corner.x;
            return a < b;
        });
        Vector<Float64> max_x;
        assignInSteps(max_x, count, Float64(0));
        forEachIndexWithInterrupt(0, count, [&](size_t i) { max_x[i] = boxes[by_min_x[i]].max_corner.x; });
        MaxTree tree;
        tree.build(max_x);

        Vector<UInt8> is_outer;
        assignInSteps(is_outer, count, UInt8(0));
        outer_shells.clear();
        for (size_t k = count; k > 0; --k)
        {
            /// A polygon is a step: there is a search for every one of them.
            checkInterrupt();
            const UInt32 shell = by_area[k - 1];
            const Point & p = shellOf(shell)[0];
            const Box & box = boxes[shell];

            const size_t candidates = static_cast<size_t>(
                std::upper_bound(by_min_x.begin(), by_min_x.end(), p.x, [&](Float64 x, UInt32 i) { return x < boxes[i].min_corner.x; })
                - by_min_x.begin());
            const bool is_covered = tree.find(p.x, candidates, [&](size_t i)
            {
                const UInt32 other = by_min_x[i];
                const Box & other_box = boxes[other];
                if (!(is_outer[other] && other_box.min_corner.x <= box.min_corner.x && other_box.max_corner.x >= box.max_corner.x
                    && other_box.min_corner.y <= box.min_corner.y && other_box.max_corner.y >= box.max_corner.y))
                    return false;
                const PointsView ring = shellOf(other);
                checkInterrupt(ring.size());
                return ringCovers(ring, p);
            });

            if (!is_covered)
            {
                is_outer[shell] = 1;
                outer_shells.push_back(shell);
            }
        }
    }

    /// Triangulates a rectangle around the polygons that has the outer polygons as its holes. The rectangle is so large
    /// that the triangles without a corner of it cover the convex hull of the polygons.
    void triangulateFrame()
    {
        const Float64 width = bounds.max_corner.x - bounds.min_corner.x;
        const Float64 height = bounds.max_corner.y - bounds.min_corner.y;
        const Float64 margin = 4 * std::sqrt(width * width + height * height);

        frame_corners[0] = Point(bounds.min_corner.x - margin, bounds.min_corner.y - margin);
        frame_corners[1] = Point(bounds.min_corner.x - margin, bounds.max_corner.y + margin);
        frame_corners[2] = Point(bounds.max_corner.x + margin, bounds.max_corner.y + margin);
        frame_corners[3] = Point(bounds.max_corner.x + margin, bounds.min_corner.y - margin);

        Geometry frame(GeometryType::Polygon);
        for (const Point & corner : frame_corners)
            frame.add(corner);
        frame.add(frame_corners[0]);
        frame.endPart();
        for (UInt32 shell : outer_shells)
        {
            checkInterrupt();
            const PointsView ring = shellOf(shell);
            frame.addPart(ring);
            checkInterruptAfterPass(ring.size());
        }

        Vector<Part> parts;
        triangulatePolygon(frame.view(parts), vertices, indexes, neighbors);

        for (size_t i = 0; i < 4; ++i)
        {
            const auto it = std::lower_bound(vertices.begin(), vertices.end(), frame_corners[i], lessXY);
            if (it == vertices.end() || !(*it == frame_corners[i]))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot make a concave hull of polygons: they are too large or too small");
            corner_vertices[i] = static_cast<UInt32>(it - vertices.begin());
        }

        const size_t triangle_count = indexes.size() / 3;
        assignInSteps(is_frame, triangle_count, UInt8(0));
        assignInSteps(ring_edges, triangle_count, UInt8(0));
        for (size_t triangle = 0; triangle < triangle_count; ++triangle)
        {
            checkInterruptAtStep(triangle);
            is_frame[triangle] = frameCornerIndex(triangle) != no_edge;
            for (size_t edge = 0; edge < 3; ++edge)
                if (neighbors[3 * triangle + edge] == none)
                    ring_edges[triangle] |= static_cast<UInt8>(1 << edge);
        }
    }

    /// Which vertex of the triangle is a corner of the frame: the first of the corners that is its vertex.
    [[nodiscard]] UInt8 frameCornerIndex(size_t triangle) const
    {
        for (UInt32 corner : corner_vertices)
            for (UInt8 i = 0; i < 3; ++i)
                if (indexes[3 * triangle + i] == corner)
                    return i;
        return no_edge;
    }

    [[nodiscard]] Float64 edgeLength(size_t triangle, size_t edge) const
    {
        const Point & a = vertices[indexes[3 * triangle + edge]];
        const Point & b = vertices[indexes[3 * triangle + (edge + 1) % 3]];
        const Float64 dx = a.x - b.x;
        const Float64 dy = a.y - b.y;
        return std::sqrt(dx * dx + dy * dy);
    }

    /// The target length is between the shortest and the longest edge between the polygons (the edges of the
    /// polygons themselves do not count).
    [[nodiscard]] Float64 targetLength() const
    {
        if (length_ratio == 0)
            return 0;

        Float64 max_length = -1;
        Float64 min_length = -1;
        const size_t triangle_count = indexes.size() / 3;
        for (size_t triangle = 0; triangle < triangle_count; ++triangle)
        {
            checkInterruptAtStep(triangle);
            if (is_frame[triangle])
                continue;
            for (size_t edge = 0; edge < 3; ++edge)
            {
                if (neighbors[3 * triangle + edge] == none)
                    continue;
                const Float64 length = edgeLength(triangle, edge);
                max_length = std::max(max_length, length);
                if (min_length < 0 || length < min_length)
                    min_length = length;
            }
        }

        /// So that all edges are kept.
        if (length_ratio == 1)
            return 2 * max_length;
        return length_ratio * (max_length - min_length) + min_length;
    }

    /// The index of the edge of the triangle that has `neighbor` on the other side.
    [[nodiscard]] UInt8 edgeTo(UInt32 triangle, UInt32 neighbor) const
    {
        for (UInt8 edge = 0; edge < 3; ++edge)
            if (neighbors[3 * triangle + edge] == neighbor)
                return edge;
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot make a concave hull of polygons that are not valid");
    }

    /// The neighbour of the removed triangle `triangle` gets an edge to the outside. Only its first such edge is
    /// remembered: see `removeBorderTriangles`.
    void addBorder(UInt32 neighbor, UInt32 triangle)
    {
        if (neighbor == none)
            return;
        border_stack.push_back(neighbor);
        if (border_edge[neighbor] == no_edge)
            border_edge[neighbor] = edgeTo(neighbor, triangle);
    }

    void unlink(UInt32 triangle)
    {
        for (size_t edge = 0; edge < 3; ++edge)
        {
            const UInt32 neighbor = neighbors[3 * triangle + edge];
            if (neighbor == none)
                continue;
            neighbors[3 * neighbor + edgeTo(neighbor, triangle)] = none;
            neighbors[3 * triangle + edge] = none;
        }
    }

    void remove(UInt32 triangle)
    {
        unlink(triangle);
        alive[triangle] = 0;
        border_edge[triangle] = no_edge;
    }

    /// The triangles with a corner of the frame are not a part of the fill. The triangle opposite to the corner
    /// is on the border of the fill.
    void removeFrameTriangles()
    {
        const size_t triangle_count = indexes.size() / 3;
        assignInSteps(alive, triangle_count, UInt8(0));
        assignInSteps(border_edge, triangle_count, no_edge);
        border_stack.clear();

        for (size_t triangle = 0; triangle < triangle_count; ++triangle)
        {
            checkInterruptAtStep(triangle);
            if (!is_frame[triangle])
            {
                alive[triangle] = 1;
                continue;
            }
            const size_t opposite_edge = (frameCornerIndex(triangle) + 1) % 3;
            const UInt32 opposite = neighbors[3 * triangle + opposite_edge];
            if (opposite != none && !is_frame[opposite])
                addBorder(opposite, static_cast<UInt32>(triangle));
            unlink(static_cast<UInt32>(triangle));
        }
    }

    /// Removes the triangles of the border whose edge to the outside is longer than the target.
    ///
    /// The result depends on the order, and on the edge by which a triangle with several edges to the outside is judged.
    /// PostGIS looks at the triangle that came to the border last, and judges a triangle by the edge that came
    /// to the outside first, even when the triangle is looked at again because of another edge. (JTS does it
    /// the other way round: the triangles in the order they came, each judged by its last edge.) This was found by
    /// experiments: with these two rules the results are the same in all cases that were tried without holes.
    void removeBorderTriangles(Float64 target_length)
    {
        while (!border_stack.empty())
        {
            checkInterrupt();
            const UInt32 triangle = border_stack.back();
            border_stack.pop_back();
            if (!alive[triangle])
                continue;
            const UInt8 edge = border_edge[triangle];
            if (edge == no_edge || !(edgeLength(triangle, edge) > target_length))
                continue;

            for (size_t i = 0; i < 3; ++i)
                addBorder(neighbors[3 * triangle + i], triangle);
            remove(triangle);
        }
    }

    /// A hole starts at a triangle inside the fill that has an edge longer than the target, and grows as the border does.
    /// A triangle on the border never starts a hole, and the border only grows, so one pass over the triangles is enough.
    ///
    /// The result depends on the order in which the holes start. Here it is the order of the triangles. PostGIS has
    /// no fixed order: for some polygons it returns different results for the same call (it seems to keep the triangles
    /// in the order of their addresses in memory), and each of the results that were seen is the result of some order.
    void removeHoleTriangles(Float64 target_length)
    {
        const size_t triangle_count = indexes.size() / 3;
        for (size_t triangle = 0; triangle < triangle_count; ++triangle)
        {
            checkInterruptAtStep(triangle);
            if (!alive[triangle])
                continue;

            bool is_seed = false;
            for (size_t edge = 0; edge < 3; ++edge)
            {
                if (neighbors[3 * triangle + edge] == none)
                {
                    is_seed = false;
                    break;
                }
                if (edgeLength(triangle, edge) > target_length)
                    is_seed = true;
            }
            if (!is_seed)
                continue;

            for (size_t edge = 0; edge < 3; ++edge)
                addBorder(neighbors[3 * triangle + edge], static_cast<UInt32>(triangle));
            remove(static_cast<UInt32>(triangle));
            removeBorderTriangles(target_length);
        }
    }

    UInt32 find(UInt32 element)
    {
        while (parent[element] != element)
        {
            parent[element] = parent[parent[element]];
            element = parent[element];
        }
        return element;
    }

    void unite(UInt32 a, UInt32 b)
    {
        a = find(a);
        b = find(b);
        if (a != b)
            parent[std::max(a, b)] = std::min(a, b);
    }

    /// Collects the edges of the fill and of the polygons, and drops the ones that are there twice: they are
    /// inside the result. (PostGIS unites the fill and the polygons in the same way, by their segments.)
    void collectEdges()
    {
        const size_t element_count = elements.size();
        const size_t triangle_count = indexes.size() / 3;

        assignNumbers(parent, element_count + triangle_count);

        /// The edges of the fill go first: so the rings of the result that have such edges go first and start
        /// with them, which is what PostGIS does.
        edges.clear();
        for (size_t triangle = 0; triangle < triangle_count; ++triangle)
        {
            checkInterruptAtStep(triangle);
            if (!alive[triangle])
                continue;
            const UInt32 element = static_cast<UInt32>(element_count + triangle);
            for (size_t edge = 0; edge < 3; ++edge)
            {
                const UInt32 neighbor = neighbors[3 * triangle + edge];
                if (neighbor != none)
                {
                    if (neighbor > triangle)
                        unite(element, static_cast<UInt32>(element_count + neighbor));
                    continue;
                }
                edges.push_back(Edge{
                    vertices[indexes[3 * triangle + edge]],
                    vertices[indexes[3 * triangle + (edge + 1) % 3]],
                    element,
                    ((ring_edges[triangle] >> edge) & 1) != 0});
            }
        }

        /// The rings of the polygons, turned so that the interior is on the right. A ring that is turned over
        /// still starts from its first point.
        for (size_t element = 0; element < element_count; ++element)
        {
            for (size_t part = elements[element].begin; part < elements[element].end; ++part)
            {
                /// A ring is a step.
                checkInterrupt();
                const PointsView ring = geometry.parts[part].points();
                const size_t size = openSize(ring);
                const int orientation = ringOrientation(ring);
                const bool is_shell = part == elements[element].begin;
                const bool is_forward = orientation == 0 || (orientation > 0) == is_shell;
                for (size_t k = 0; k < size; ++k)
                {
                    checkInterruptAtStep(k);
                    const size_t i = is_forward ? k : size - 1 - k;
                    const Point & a = ring[i];
                    const Point & b = ring[i + 1 == size ? 0 : i + 1];
                    if (a == b)
                        continue;
                    edges.push_back(Edge{is_forward ? a : b, is_forward ? b : a, static_cast<UInt32>(element), false});
                }
                checkInterruptAfterPass(size);
            }
        }

        if (edges.size() > std::numeric_limits<UInt32>::max() / 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many vertices for a concave hull of polygons");

        /// The equal segments together, whatever their directions are.
        auto low = [](const Edge & edge) -> const Point & { return lessXY(edge.to, edge.from) ? edge.to : edge.from; };
        auto high = [](const Edge & edge) -> const Point & { return lessXY(edge.to, edge.from) ? edge.from : edge.to; };
        /// The numbers of the edges are in the comparison, so no two edges are equivalent and the order does not
        /// depend on how the sort is done.
        assignNumbers(order, edges.size());
        interruptibleSort(order.begin(), order.end(), [&](UInt32 a, UInt32 b)
        {
            const Point & a_low = low(edges[a]);
            const Point & b_low = low(edges[b]);
            if (!(a_low == b_low))
                return lessXY(a_low, b_low);
            const Point & a_high = high(edges[a]);
            const Point & b_high = high(edges[b]);
            if (!(a_high == b_high))
                return lessXY(a_high, b_high);
            return a < b;
        });

        Vector<UInt8> is_live;
        assignInSteps(is_live, edges.size(), UInt8(0));
        size_t begin = 0;
        while (begin < order.size())
        {
            const Edge & first = edges[order[begin]];
            size_t end = begin + 1;
            while (end < order.size() && low(edges[order[end]]) == low(first) && high(edges[order[end]]) == high(first))
                ++end;
            /// The edges of the group are the steps.
            checkInterrupt(end - begin);

            if (end - begin == 1)
            {
                /// The fill is outside of a polygon along an edge of it, but the polygon has no such edge: its edge
                /// is longer, because a vertex of another polygon is on it.
                if (first.is_ring_edge)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Cannot make a concave hull of polygons that are not noded: the point ({}, {}) of a polygon is on an edge of "
                        "another polygon",
                        first.from.x, first.from.y);
                is_live[order[begin]] = 1;
            }
            else
            {
                for (size_t i = begin + 1; i < end; ++i)
                    unite(first.element, edges[order[i]].element);
            }
            begin = end;
        }

        live.clear();
        for (size_t i = 0; i < edges.size(); ++i)
        {
            checkInterruptAtStep(i);
            if (is_live[i])
                live.push_back(static_cast<UInt32>(i));
        }
    }

    [[nodiscard]] const Edge & liveEdge(UInt32 index) const { return edges[live[index]]; }

    /// Finds for every edge the edges that start where it ends.
    void linkEdges()
    {
        const size_t count = live.size();
        /// The numbers of the edges are in the comparison: no two edges are equivalent.
        assignNumbers(by_from, count);
        interruptibleSort(by_from.begin(), by_from.end(), [&](UInt32 a, UInt32 b)
        {
            const Point & a_from = liveEdge(a).from;
            const Point & b_from = liveEdge(b).from;
            if (!(a_from == b_from))
                return lessXY(a_from, b_from);
            return a < b;
        });

        assignInSteps(group_end, count, UInt32(0));
        assignInSteps(from_group, count, UInt32(0));
        size_t begin = 0;
        while (begin < count)
        {
            size_t end = begin + 1;
            while (end < count && liveEdge(by_from[end]).from == liveEdge(by_from[begin]).from)
                ++end;
            /// The edges of the group are the steps.
            checkInterrupt(end - begin);
            group_end[begin] = static_cast<UInt32>(end);
            for (size_t i = begin; i < end; ++i)
                from_group[by_from[i]] = static_cast<UInt32>(begin);
            begin = end;
        }

        assignInSteps(to_group, count, none);
        for (size_t i = 0; i < count; ++i)
        {
            checkInterruptAtStep(i);
            const Point & to = liveEdge(static_cast<UInt32>(i)).to;
            const auto it = std::lower_bound(
                by_from.begin(), by_from.end(), to, [&](UInt32 edge, const Point & p) { return lessXY(liveEdge(edge).from, p); });
            if (it != by_from.end() && liveEdge(*it).from == to)
                to_group[i] = static_cast<UInt32>(it - by_from.begin());
        }
    }

    /// The edge that follows on the boundary of the same face: the interior is on the right of the edge, so it is
    /// the first edge counterclockwise from the way back.
    [[nodiscard]] UInt32 nextEdge(UInt32 current) const
    {
        const UInt32 group = to_group[current];
        if (group == none)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot make a concave hull of polygons that are not valid: they overlap");

        UInt32 best = by_from[group];
        const UInt32 end = group_end[group];
        if (end - group > 1)
        {
            /// Every edge that comes to a vertex goes through all the edges that leave it, and there can be many of them.
            checkInterrupt(end - group);
            const Edge & incoming = liveEdge(current);
            for (UInt32 i = group + 1; i < end; ++i)
                if (isAngleBefore(incoming.to, incoming.from, liveEdge(by_from[i]).to, liveEdge(best).to))
                    best = by_from[i];
        }
        return best;
    }

    /// Takes the edges of the stack from `position` on as a ring.
    void takeRing(size_t position)
    {
        const size_t begin = ring_points.size();
        for (size_t i = position; i < stack.size(); ++i)
        {
            checkInterruptAtStep(i);
            ring_points.push_back(liveEdge(stack[i]).from);
            stack_position[from_group[stack[i]]] = 0;
        }
        ring_points.push_back(ring_points[begin]);

        const int orientation = ringOrientation(PointsView(ring_points.data() + begin, ring_points.size() - begin));
        if (orientation == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot make a concave hull of polygons that are not valid: they overlap");

        rings.push_back(Ring{begin, ring_points.size(), find(liveEdge(stack[position]).element), orientation > 0});
        stack.resize(position);
    }

    /// Walks along the boundaries of the faces. A boundary that comes to a vertex again has made a ring: so a hole
    /// that touches the exterior ring is a ring of its own, as in a valid polygon.
    void traceRings()
    {
        const size_t count = live.size();
        assignInSteps(used, count, UInt8(0));
        assignInSteps(stack_position, count, UInt32(0));
        stack.clear();
        ring_points.clear();
        rings.clear();

        for (size_t start = 0; start < count; ++start)
        {
            checkInterruptAtStep(start);
            if (used[start])
                continue;

            UInt32 current = static_cast<UInt32>(start);
            do
            {
                /// An edge is a step.
                checkInterrupt();
                if (used[current])
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot make a concave hull of polygons that are not valid: they overlap");
                used[current] = 1;

                const UInt32 vertex = from_group[current];
                if (stack_position[vertex] != 0)
                    takeRing(stack_position[vertex] - 1);
                stack_position[vertex] = static_cast<UInt32>(stack.size() + 1);
                stack.push_back(current);

                current = nextEdge(current);
            } while (current != start);

            takeRing(0);
        }
    }

    /// A face of the result is a polygon: its clockwise ring and its counterclockwise rings.
    void buildResult(Geometry & result)
    {
        assignInSteps(shell_of_face, parent.size(), none);
        size_t shell_count = 0;
        for (size_t i = 0; i < rings.size(); ++i)
        {
            checkInterruptAtStep(i);
            if (!rings[i].is_shell)
                continue;
            if (shell_of_face[rings[i].face] != none)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot make a concave hull of polygons that are not valid: they overlap");
            shell_of_face[rings[i].face] = static_cast<UInt32>(i);
            ++shell_count;
        }
        for (size_t i = 0; i < rings.size(); ++i)
        {
            checkInterruptAtStep(i);
            if (shell_of_face[rings[i].face] == none)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot make a concave hull of polygons that are not valid: they overlap");
        }

        /// The polygons in the order of their exterior rings; the holes of a polygon in their order.
        /// The numbers of the rings are in the comparison: no two rings are equivalent.
        assignNumbers(order, rings.size());
        interruptibleSort(order.begin(), order.end(), [&](UInt32 a, UInt32 b)
        {
            const UInt32 a_shell = shell_of_face[rings[a].face];
            const UInt32 b_shell = shell_of_face[rings[b].face];
            if (a_shell != b_shell)
                return a_shell < b_shell;
            if (rings[a].is_shell != rings[b].is_shell)
                return rings[a].is_shell;
            return a < b;
        });

        const bool is_multi = shell_count != 1;
        result.clear(is_multi ? GeometryType::MultiPolygon : GeometryType::Polygon);
        result.points.reserve(ring_points.size());
        for (size_t i = 0; i < order.size(); ++i)
        {
            /// A ring is a step.
            checkInterrupt();
            const Ring & ring = rings[order[i]];
            if (is_multi && ring.is_shell && i != 0)
                result.endPolygon();
            result.addPart(PointsView(ring_points.data() + ring.begin, ring.end - ring.begin));
            checkInterruptAfterPass(ring.end - ring.begin);
        }
        if (is_multi)
            result.endPolygon();
    }
};

}

void concaveHullOfPolygons(const GeometryView & geometry, Float64 length_ratio, bool allow_holes, Geometry & result)
{
    if (length_ratio < 0 || length_ratio > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The length ratio of a concave hull must be from 0 to 1, got {}", length_ratio);

    PolygonsHull hull(geometry, length_ratio, allow_holes);
    hull.build(result);
}

}

}
