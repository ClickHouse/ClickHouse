#include <Common/Geometry/PolygonHull.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/Predicates.h>
#include <Common/Geometry/SimplifyTopologyBoxTree.h>

#include <algorithm>
#include <cmath>
#include <limits>

/** The algorithm follows `PolygonHullSimplifier`, `RingHull`, `RingHullIndex`, `LinkedRing` and
  * `VertexSequencePackedRtree` of JTS (which GEOS, and so PostGIS, has a port of), with other data:
  *
  * - The vertices of all rings are in one array with the links to the next and the previous vertex of the ring.
  * - One hierarchy of bounding boxes of 16, 256, ... consecutive vertices of that array, with the counters of the
  *   vertices that are left, finds the vertices inside a corner; a query walks only the part of it that covers the ring.
  * - The rings that a corner could run into are found by an index of their envelopes instead of a scan of all rings.
  * - The queue of the corners of a ring is a binary heap in an array that all rings use in turn.
  */

/// A multiplication and an addition must not be contracted to one fused operation: the distances and the areas decide
/// which points are removed, and the results must be the same on every architecture and the same as in PostGIS.
/// ClickHouse is compiled with `-ffp-contract=off`; this keeps the code correct with the default setting of the compiler as well.
#pragma STDC FP_CONTRACT OFF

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

constexpr UInt32 removed = std::numeric_limits<UInt32>::max();
constexpr size_t node_shift = 4;
constexpr size_t node_size = static_cast<size_t>(1) << node_shift;

/// `Orientation.isCCW` of JTS for the ring `v[0] .. v[count - 1]` followed by `v[0]` again: the orientation
/// of the highest corner, or of the flat top. False if the ring is flat or has less than three vertices.
bool isCounterclockwise(const Point * v, size_t count)
{
    if (count < 3)
        return false;

    auto at = [&](size_t i) -> const Point & { return v[i == count ? 0 : i]; };

    /// The highest point that ends a rising segment, and the point where that segment starts.
    Point up_high = v[0];
    Point up_low = v[0];
    Float64 previous_y = up_high.y;
    size_t up_high_index = 0;
    for (size_t i = 1; i <= count; ++i)
    {
        checkInterruptAtStep(i);
        const Float64 y = at(i).y;
        if (y > previous_y && y >= up_high.y)
        {
            up_high = at(i);
            up_high_index = i;
            up_low = at(i - 1);
        }
        previous_y = y;
    }
    if (up_high_index == 0)
        return false;

    /// The next point that is lower. There is one, because the ring is not flat.
    size_t down_low_index = up_high_index;
    do
    {
        /// A flat top can be of millions of points.
        checkInterrupt();
        down_low_index = (down_low_index + 1) % count;
    } while (down_low_index != up_high_index && v[down_low_index].y == up_high.y);

    const Point & down_low = v[down_low_index];
    const Point & down_high = v[down_low_index > 0 ? down_low_index - 1 : count - 1];

    if (up_high == down_high)
    {
        /// A pointed cap. If it goes up and down the same way, the orientation is not known.
        if (up_low == up_high || down_low == up_high || up_low == down_low)
            return false;
        return sideExact(up_low, up_high, down_low) > 0;
    }

    /// A flat top: its direction is the orientation.
    return down_high.x - up_high.x < 0;
}

/// `Triangle.intersects` of JTS: the point is inside the triangle or on its border.
bool triangleCovers(const Point & a, const Point & b, const Point & c, const Point & p)
{
    const int exterior = sideExact(a, b, c) > 0 ? -1 : 1;
    if (exterior == sideExact(a, b, p))
        return false;
    if (exterior == sideExact(b, c, p))
        return false;
    if (exterior == sideExact(c, a, p))
        return false;
    return true;
}

struct Ring
{
    /// Its vertices, without the closing one, are `points[begin .. end)`.
    UInt32 begin = 0;
    UInt32 end = 0;
    /// How many of them are left.
    UInt32 size = 0;
    UInt32 polygon = 0;
};

/// A corner of a ring that can be removed: a concave or a flat one.
struct Corner
{
    Float64 area;
    UInt32 index;
    UInt32 prev;
    UInt32 next;
};

/// The corner with the least area goes first; of equal ones, the one with the least index.
bool goesBefore(const Corner & a, const Corner & b)
{
    return a.area < b.area || (a.area == b.area && a.index < b.index);
}

/// A binary heap of corners.
class CornerQueue
{
public:
    void clear() { heap.clear(); }
    [[nodiscard]] bool empty() const { return heap.empty(); }

    /// The memory for the corners of a ring before they are added: the heap of a ring of tens of millions
    /// of points is more than a gigabyte, and an array that is full copies itself in one pass.
    void reserve(size_t count) { reserveWithInterrupt(heap, count); }

    void push(const Corner & corner)
    {
        size_t hole = heap.size();
        pushBackWithInterrupt(heap, corner);
        while (hole > 0)
        {
            const size_t parent = (hole - 1) / 2;
            if (!goesBefore(corner, heap[parent]))
                break;
            heap[hole] = heap[parent];
            hole = parent;
        }
        heap[hole] = corner;
    }

    Corner pop()
    {
        const Corner top = heap.front();
        const Corner last = heap.back();
        heap.pop_back();
        const size_t count = heap.size();
        if (count != 0)
        {
            size_t hole = 0;
            while (true)
            {
                size_t child = 2 * hole + 1;
                if (child >= count)
                    break;
                if (child + 1 < count && goesBefore(heap[child + 1], heap[child]))
                    ++child;
                if (!goesBefore(heap[child], last))
                    break;
                heap[hole] = heap[child];
                hole = child;
            }
            heap[hole] = last;
        }
        return top;
    }

private:
    Vector<Corner> heap;
};

class HullBuilder
{
public:
    HullBuilder(const GeometryView & geometry, Float64 vertex_fraction_, bool is_outer_)
        : vertex_fraction(vertex_fraction_), is_outer(is_outer_)
    {
        size_t total = 0;
        for (const Part & part : geometry.parts)
            total += part.size;
        checkInterruptAfterPass(geometry.parts.size());
        if (total >= removed)
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many points to simplify: {}", total);

        const auto & parts = geometry.parts;
        points.reserve(total);
        assignWithInterrupt(part_rings, parts.size(), removed);

        UInt32 polygon = 0;
        size_t polygon_begin = 0;
        for (size_t i = 0; i < parts.size(); ++i)
        {
            checkInterrupt();
            if (i != 0 && parts[i].starts_polygon)
            {
                ++polygon;
                polygon_begin = i;
            }
            /// A polygon without the exterior ring is empty, and an empty hole is not a hole.
            if (parts[i].size == 0 || parts[polygon_begin].size == 0)
                continue;

            const bool is_exterior = i == polygon_begin;
            part_rings[i] = static_cast<UInt32>(rings.size());
            addRing(parts[i].points(), is_exterior == is_outer, polygon);
        }
        polygon_count = parts.empty() ? 0 : polygon + 1;

        buildVertexIndex();
    }

    void compute()
    {
        if (rings.empty())
            return;

        /// The rings that a corner could run into: all rings, if the exterior rings of several polygons grow;
        /// the rings of the polygon, if its holes grow; otherwise only the ring itself.
        const bool all_rings = is_outer && polygon_count > 1;
        if (all_rings || !is_outer)
        {
            Vector<Box> boxes;
            boxes.reserve(rings.size());
            for (const Ring & ring : rings)
            {
                checkInterrupt();
                Box box(points[ring.begin], points[ring.begin]);
                forEachIndexWithInterrupt(ring.begin + 1, ring.end, [&](size_t i) { expand(box, points[i]); });
                boxes.push_back(box);
            }
            ring_index.build(boxes);
        }

        for (size_t i = 0; i < rings.size(); ++i)
        {
            checkInterrupt();
            bool has_other_rings = all_rings;
            if (!is_outer)
            {
                /// The rings of a polygon are consecutive.
                const UInt32 polygon = rings[i].polygon;
                has_other_rings = (i > 0 && rings[i - 1].polygon == polygon) || (i + 1 < rings.size() && rings[i + 1].polygon == polygon);
            }
            computeRing(i, has_other_rings, all_rings);
        }
    }

    [[nodiscard]] bool hasRing(size_t part) const { return part_rings[part] != removed; }

    /// Adds the vertices that are left of the ring of a part, without repeated points, and closes the ring.
    void appendResult(size_t part, Geometry & result) const
    {
        const Ring & ring = rings[part_rings[part]];
        const size_t start = result.points.size();
        /// In blocks, with a look at the query between them, and with the point that was added last in a variable:
        /// the loop does not read the end of the result again for every vertex.
        const UInt32 * const prev_data = prev.data();
        const Point * const point_data = points.data();
        bool has_last = false;
        Point last;
        forEachIndexWithInterrupt(ring.begin, ring.end, [&](size_t i)
        {
            if (prev_data[i] == removed)
                return;
            const Point point = point_data[i];
            if (has_last && last == point)
                return;
            result.add(point);
            last = point;
            has_last = true;
        });
        if (!(result.points.back() == result.points[start]))
            result.add(Point(result.points[start]));
        if (result.points.size() - start < 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A ring of the polygon has only one distinct point ({}, {})",
                result.points[start].x, result.points[start].y);
    }

private:
    const Float64 vertex_fraction;
    const bool is_outer;

    Vector<Point> points;
    /// The next and the previous vertex of the ring, or `removed`.
    Vector<UInt32> next;
    Vector<UInt32> prev;
    Vector<Ring> rings;
    /// The ring of every part of the geometry, or `removed` if the part gives no ring.
    Vector<UInt32> part_rings;
    size_t polygon_count = 0;

    /// The bounding boxes of the nodes and the numbers of the vertices that are left under them.
    /// A node of the level `l` covers `node_size ^ (l + 1)` consecutive vertices.
    Vector<Box> node_boxes;
    Vector<UInt32> node_alive;
    Vector<size_t> level_offsets;

    CountingBoxTree ring_index;
    CornerQueue queue;

    static void expand(Box & box, const Point & point)
    {
        box.min_corner.x = std::min(box.min_corner.x, point.x);
        box.min_corner.y = std::min(box.min_corner.y, point.y);
        box.max_corner.x = std::max(box.max_corner.x, point.x);
        box.max_corner.y = std::max(box.max_corner.y, point.y);
    }

    static bool intersects(const Box & a, const Box & b)
    {
        return a.min_corner.x <= b.max_corner.x && a.max_corner.x >= b.min_corner.x && a.min_corner.y <= b.max_corner.y
            && a.max_corner.y >= b.min_corner.y;
    }

    /// Copies a ring in the orientation of its hull: clockwise if it grows outwards, counterclockwise otherwise.
    void addRing(PointsView ring, bool clockwise, UInt32 polygon)
    {
        /// The rings are closed; one that is not is taken as if it were.
        const size_t count = ring.size() > 1 && ring.front() == ring.back() ? ring.size() - 1 : ring.size();

        Ring res;
        res.begin = static_cast<UInt32>(points.size());
        res.size = static_cast<UInt32>(count);
        res.polygon = polygon;

        if (clockwise == isCounterclockwise(ring.data(), count))
        {
            /// The closed ring is reversed, so the first point stays the first one.
            points.push_back(ring[0]);
            for (size_t i = count - 1; i > 0; --i)
            {
                checkInterruptAtStep(i);
                points.push_back(ring[i]);
            }
        }
        else
            appendWithInterrupt(points, ring.data(), ring.data() + count);

        res.end = static_cast<UInt32>(points.size());
        for (UInt32 i = res.begin; i < res.end; ++i)
        {
            checkInterruptAtStep(i);
            next.push_back(i + 1 == res.end ? res.begin : i + 1);
            prev.push_back(i == res.begin ? res.end - 1 : i - 1);
        }
        rings.push_back(res);
    }

    void buildVertexIndex()
    {
        constexpr Float64 infinity = std::numeric_limits<Float64>::infinity();
        const Box nothing{Point{infinity, infinity}, Point{-infinity, -infinity}};

        size_t count = points.size();
        size_t below_begin = 0;
        level_offsets.push_back(0);
        bool is_first = true;
        do
        {
            const size_t node_count = (count + node_size - 1) / node_size;
            for (size_t node = 0; node < node_count; ++node)
            {
                checkInterruptAtStep(node);
                const size_t child_begin = node * node_size;
                const size_t child_end = std::min(count, child_begin + node_size);
                Box box = nothing;
                UInt32 alive = 0;
                for (size_t child = child_begin; child < child_end; ++child)
                {
                    if (is_first)
                    {
                        expand(box, points[child]);
                        ++alive;
                    }
                    else
                    {
                        expand(box, node_boxes[below_begin + child].min_corner);
                        expand(box, node_boxes[below_begin + child].max_corner);
                        alive += node_alive[below_begin + child];
                    }
                }
                node_boxes.push_back(box);
                node_alive.push_back(alive);
            }
            below_begin = level_offsets.back();
            level_offsets.push_back(node_boxes.size());
            count = node_count;
            is_first = false;
        } while (count > 1);
    }

    void removeFromVertexIndex(UInt32 vertex)
    {
        size_t node = vertex;
        for (size_t level = 0; level + 1 < level_offsets.size(); ++level)
        {
            node /= node_size;
            --node_alive[level_offsets[level] + node];
        }
    }

    /// Calls `callback(vertex)` for the vertices `[begin, end)` that are left and are in the box, until it returns true.
    /// The children of a node are tested before the call for them: most of them are rejected, and that must be cheap.
    /// The depth of the recursion is the number of levels: at most 8.
    template <typename Callback>
    [[nodiscard]] bool anyVertexInBox(size_t level, size_t node, size_t begin, size_t end, const Box & box, Callback & callback) const
    {
        /// The box of a corner of a star has most of the vertices of the star inside.
        checkInterrupt();
        if (level == 0)
        {
            const size_t first = std::max(node * node_size, begin);
            const size_t last = std::min((node + 1) * node_size, end);
            for (size_t vertex = first; vertex < last; ++vertex)
                if (prev[vertex] != removed && coveredBy(points[vertex], box) && callback(static_cast<UInt32>(vertex)))
                    return true;
            return false;
        }

        /// The number of vertices under a child.
        const size_t span = static_cast<size_t>(1) << (node_shift * level);
        const size_t children = level_offsets[level - 1];

        const size_t first = std::max(node * node_size, begin / span);
        const size_t last = std::min((node + 1) * node_size, (end - 1) / span + 1);
        for (size_t child = first; child < last; ++child)
            if (node_alive[children + child] != 0 && intersects(node_boxes[children + child], box)
                && anyVertexInBox(level - 1, child, begin, end, box, callback))
                return true;
        return false;
    }

    /// `RingHull.hasIntersectingVertex`: a vertex of the ring, other than the three of the corner, is in the triangle of the corner.
    [[nodiscard]] bool hasVertexInCorner(const Corner & corner, const Box & corner_box, const Ring & ring) const
    {
        const Point & a = points[corner.prev];
        const Point & b = points[corner.index];
        const Point & c = points[corner.next];
        auto callback = [&](UInt32 vertex)
        {
            if (vertex == corner.index || vertex == corner.prev || vertex == corner.next)
                return false;
            return triangleCovers(a, b, c, points[vertex]);
        };
        return anyVertexInBox(level_offsets.size() - 2, 0, ring.begin, ring.end, corner_box, callback);
    }

    void addCorner(UInt32 index)
    {
        const Point & a = points[prev[index]];
        const Point & b = points[index];
        const Point & c = points[next[index]];
        /// The convex corners (they turn clockwise, as the ring does) stay.
        if (sideExact(a, b, c) < 0)
            return;
        const Float64 area = std::fabs(((c.x - a.x) * (b.y - a.y) - (b.x - a.x) * (c.y - a.y)) / 2);
        queue.push(Corner{area, index, prev[index], next[index]});
    }

    void computeRing(size_t ring_number, bool has_other_rings, bool all_rings)
    {
        Ring & ring = rings[ring_number];

        /// NaN: no target, nothing is removed.
        if (std::isnan(vertex_fraction))
            return;
        const UInt32 target = static_cast<UInt32>(std::ceil(vertex_fraction * static_cast<Float64>(ring.size)));

        queue.clear();
        queue.reserve(ring.end - ring.begin);
        for (UInt32 i = ring.begin; i < ring.end; ++i)
        {
            checkInterruptAtStep(i);
            addCorner(i);
        }

        while (!queue.empty() && ring.size > 3)
        {
            checkInterrupt();
            const Corner corner = queue.pop();
            /// A corner is not what it was if a neighbour of it was removed.
            if (prev[corner.index] != corner.prev || next[corner.index] != corner.next)
                continue;
            if (ring.size < target)
                return;

            Box corner_box(points[corner.prev], points[corner.prev]);
            expand(corner_box, points[corner.next]);
            expand(corner_box, points[corner.index]);

            if (hasVertexInCorner(corner, corner_box, ring))
                continue;
            if (has_other_rings)
            {
                const bool is_blocked = ring_index.anyIntersecting(corner_box, [&](size_t other)
                {
                    if (other == ring_number || (!all_rings && rings[other].polygon != ring.polygon))
                        return false;
                    return hasVertexInCorner(corner, corner_box, rings[other]);
                });
                if (is_blocked)
                    continue;
            }

            /// Remove the corner; its neighbours are new corners.
            next[corner.prev] = corner.next;
            prev[corner.next] = corner.prev;
            next[corner.index] = removed;
            prev[corner.index] = removed;
            --ring.size;
            removeFromVertexIndex(corner.index);
            addCorner(corner.prev);
            addCorner(corner.next);
        }
    }
};

}

void simplifyPolygonHull(const GeometryView & geometry, Float64 vertex_fraction, bool is_outer, Geometry & result)
{
    if (geometry.dimension != Dimension::Areal)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The geometry for the polygon hull must be a polygon or a multi-polygon");

    /// The sign is ignored, and the fraction is not more than 1. NaN stays.
    const Float64 fraction = std::min(std::fabs(vertex_fraction), 1.0);

    if (fraction == 1.0)
    {
        result.assign(geometry);
        return;
    }

    HullBuilder builder(geometry, fraction, is_outer);
    builder.compute();

    const auto & parts = geometry.parts;
    if (geometry.type == GeometryType::Ring && parts.size() == 1)
    {
        result.clear(GeometryType::Ring);
        if (builder.hasRing(0))
            builder.appendResult(0, result);
        return;
    }

    const bool is_multi = geometry.type == GeometryType::MultiPolygon;
    result.clear(is_multi ? GeometryType::MultiPolygon : GeometryType::Polygon);
    for (size_t i = 0; i < parts.size(); ++i)
    {
        checkInterrupt();
        if (is_multi && i != 0 && parts[i].starts_polygon)
            result.endPolygon();
        if (builder.hasRing(i))
        {
            builder.appendResult(i, result);
            result.endPart();
        }
    }
    if (is_multi && !parts.empty())
        result.endPolygon();
}

void simplifyPolygonHull(const GeometryView & geometry, Float64 vertex_fraction, Geometry & result)
{
    simplifyPolygonHull(geometry, vertex_fraction, true, result);
}

}

}
