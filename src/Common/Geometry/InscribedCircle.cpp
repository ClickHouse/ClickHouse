#include <Common/Geometry/InscribedCircle.h>

#include <Common/Exception.h>
#include <Common/Geometry/Collections.h>
#include <Common/Geometry/ConvexHull.h>
#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/PackedTreeSize.h>
#include <Common/Geometry/Predicates.h>
#include <Common/Geometry/TopologyOverlay.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <numbers>
#include <optional>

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

constexpr Float64 infinity = std::numeric_limits<Float64>::infinity();

Float64 pointDistance(const Point & a, const Point & b)
{
    const Float64 dx = a.x - b.x;
    const Float64 dy = a.y - b.y;
    return std::sqrt(dx * dx + dy * dy);
}

/// The distance from a point to a segment, calculated as JTS `Distance.pointToSegment` does: the cells are compared
/// by these numbers, so the order of the search is the one of PostGIS only if they are the same.
Float64 pointToSegment(const Point & p, const Point & a, const Point & b)
{
    if (a.x == b.x && a.y == b.y)
        return pointDistance(p, a);

    const Float64 length_squared = (b.x - a.x) * (b.x - a.x) + (b.y - a.y) * (b.y - a.y);
    const Float64 r = ((p.x - a.x) * (b.x - a.x) + (p.y - a.y) * (b.y - a.y)) / length_squared;
    if (r <= 0.0)
        return pointDistance(p, a);
    if (r >= 1.0)
        return pointDistance(p, b);

    const Float64 s = ((a.y - p.y) * (b.x - a.x) - (a.x - p.x) * (b.y - a.y)) / length_squared;
    return std::fabs(s) * std::sqrt(length_squared);
}

/// The point of the segment that is nearest to `p` (as JTS `LineSegment.closestPoint`).
Point closestPointOfSegment(const Point & p, const Point & a, const Point & b)
{
    Float64 factor = std::numeric_limits<Float64>::quiet_NaN();
    if (p == a)
        factor = 0.0;
    else if (p == b)
        factor = 1.0;
    else
    {
        const Float64 dx = b.x - a.x;
        const Float64 dy = b.y - a.y;
        const Float64 length_squared = dx * dx + dy * dy;
        if (length_squared > 0.0)
            factor = ((p.x - a.x) * dx + (p.y - a.y) * dy) / length_squared;
    }

    if (factor > 0.0 && factor < 1.0)
        return Point(a.x + factor * (b.x - a.x), a.y + factor * (b.y - a.y));

    return pointDistance(a, p) < pointDistance(b, p) ? a : b;
}

Box emptyBox()
{
    return Box(Point(infinity, infinity), Point(-infinity, -infinity));
}

void extend(Box & box, const Point & point)
{
    box.min_corner.x = std::min(box.min_corner.x, point.x);
    box.min_corner.y = std::min(box.min_corner.y, point.y);
    box.max_corner.x = std::max(box.max_corner.x, point.x);
    box.max_corner.y = std::max(box.max_corner.y, point.y);
}

void extend(Box & box, const Box & other)
{
    box.min_corner.x = std::min(box.min_corner.x, other.min_corner.x);
    box.min_corner.y = std::min(box.min_corner.y, other.min_corner.y);
    box.max_corner.x = std::max(box.max_corner.x, other.max_corner.x);
    box.max_corner.y = std::max(box.max_corner.y, other.max_corner.y);
}

/// The position of a cell of a grid of 65536 x 65536 cells on the Hilbert curve: facets that are near on the curve
/// are near on the plane.
UInt32 hilbertIndex(UInt32 x, UInt32 y)
{
    UInt32 index = 0;
    for (UInt32 s = 1U << 15; s > 0; s >>= 1)
    {
        const UInt32 rx = (x & s) != 0;
        const UInt32 ry = (y & s) != 0;
        index += s * s * ((3 * rx) ^ ry);
        if (ry == 0)
        {
            if (rx == 1)
            {
                x = 65535 - x;
                y = 65535 - y;
            }
            std::swap(x, y);
        }
    }
    return index;
}

/** The facets of a geometry (the points of a point-like geometry, the segments of lines and rings) in a packed tree
  * of bounding boxes, for two questions about a point: how far the nearest facet is, and whether the point is
  * inside the rings. It is what `IndexedFacetDistance` and `IndexedPointInAreaLocator` are in JTS.
  *
  * A leaf of the tree is up to `node_size` consecutive segments of one line or ring: they are near each other, and
  * the leaf refers to the points of the geometry instead of copying them (as `FacetSequence` in JTS does). The leaves
  * are sorted along the Hilbert curve. The points of a point-like geometry are copied and sorted along the curve
  * themselves, and a leaf is up to `node_size` consecutive ones of them. A node of every next level is the box of
  * `node_size` consecutive nodes of the previous level. The top level has one node.
  *
  * The geometry must outlive the tree, and the tree must not be copied.
  */
class FacetTree
{
public:
    static constexpr size_t node_size = 8;

    /// A line of one point is a point. A ring that is not closed gets its closing segment.
    explicit FacetTree(const GeometryView & geometry)
    {
        if (geometry.dimension == Dimension::Pointlike)
            addPoints(geometry);
        else
            addLines(geometry);
        build();
    }

    /// The segments of one line.
    explicit FacetTree(PointsView line)
    {
        UInt64 id = 0;
        addLine(line, id);
        build();
    }

    FacetTree(const FacetTree &) = delete;
    FacetTree & operator=(const FacetTree &) = delete;

    /// The distance from the point to the nearest facet. `nearest` is the position of that facet (for `nearestPoint`):
    /// of the facets at the same distance, the first one in the order of the geometry. The tree must not be empty.
    [[nodiscard]] Float64 distance(const Point & p, size_t & nearest) const
    {
        Entry stack[stack_capacity];
        size_t stack_size = 0;
        stack[stack_size] = Entry{0.0, level_offsets.size() - 2, 0};
        ++stack_size;

        Float64 best = infinity;
        /// A box is skipped if the square of its distance is greater than this: the square of the best distance with
        /// a margin for the rounding errors of both.
        Float64 best_bound = infinity;
        UInt64 best_id = std::numeric_limits<UInt64>::max();
        size_t best_position = 0;
        size_t opened = 0;

        while (stack_size != 0)
        {
            --stack_size;
            const Entry entry = stack[stack_size];
            if (entry.distance_squared > best_bound)
                continue;
            ++opened;
            checkOpenedNodes(opened);

            if (entry.level == 0)
            {
                const Leaf & leaf = leaves[entry.index];
                for (size_t i = 0; i < leaf.count; ++i)
                {
                    const Float64 d = pointToSegment(p, leaf.points[i], leaf.points[i + leaf.step]);
                    if (!(d <= best))
                        continue;

                    const UInt64 id = leaf.ids ? leaf.ids[i] : leaf.first_id + i;
                    if (d < best || id < best_id)
                    {
                        best = d;
                        best_id = id;
                        best_position = entry.index * node_size + i;
                        best_bound = d * d * (1.0 + 64 * std::numeric_limits<Float64>::epsilon());
                    }
                }
                continue;
            }

            /// The children that can have a nearer facet, the nearest one on the top of the stack.
            const size_t begin = entry.index * node_size;
            const size_t child_level = entry.level - 1;
            const size_t child_level_begin = level_offsets[child_level];
            const size_t end = std::min(level_offsets[child_level + 1] - child_level_begin, begin + node_size);
            const size_t first_pushed = stack_size;
            for (size_t child = begin; child < end; ++child)
            {
                const Float64 d2 = boxDistanceSquared(nodes[child_level_begin + child], p);
                if (d2 > best_bound)
                    continue;

                size_t position = stack_size;
                ++stack_size;
                while (position > first_pushed && stack[position - 1].distance_squared < d2)
                {
                    stack[position] = stack[position - 1];
                    --position;
                }
                stack[position] = Entry{d2, child_level, child};
            }
        }

        nearest = best_position;
        return best;
    }

    /// The point of the facet at `position` that is nearest to `p`.
    [[nodiscard]] Point nearestPoint(const Point & p, size_t position) const
    {
        const Leaf & leaf = leaves[position / node_size];
        const size_t i = position % node_size;
        const Point & a = leaf.points[i];
        const Point & b = leaf.points[i + leaf.step];
        if (a == b)
            return a;
        return closestPointOfSegment(p, a, b);
    }

    /// The position of the point relative to the area that the facets bound, by the even-odd rule over all rings
    /// (as JTS `RayCrossingCounter`): 1 inside, 0 on a facet, -1 outside.
    [[nodiscard]] int locate(const Point & p) const
    {
        if (leaves.empty())
            return -1;

        Entry stack[stack_capacity];
        size_t stack_size = 0;
        if (isStabbed(nodes.back(), p))
        {
            stack[stack_size] = Entry{0.0, level_offsets.size() - 2, 0};
            ++stack_size;
        }

        size_t crossings = 0;
        size_t opened = 0;
        while (stack_size != 0)
        {
            --stack_size;
            const Entry entry = stack[stack_size];
            ++opened;
            checkOpenedNodes(opened);
            if (entry.level == 0)
            {
                const Leaf & leaf = leaves[entry.index];
                for (size_t i = 0; i < leaf.count; ++i)
                {
                    const Point & a = leaf.points[i];
                    const Point & b = leaf.points[i + leaf.step];

                    /// The segment is on the left of the point.
                    if (a.x < p.x && b.x < p.x)
                        continue;

                    if (p.x == b.x && p.y == b.y)
                        return 0;

                    /// A horizontal segment is not counted, unless the point is on it.
                    if (a.y == p.y && b.y == p.y)
                    {
                        if (p.x >= std::min(a.x, b.x) && p.x <= std::max(a.x, b.x))
                            return 0;
                        continue;
                    }

                    /// A segment that goes up has its lower end and has not its upper end; the one that goes down
                    /// the other way round: so a vertex on the ray is counted once.
                    if ((a.y > p.y && b.y <= p.y) || (b.y > p.y && a.y <= p.y))
                    {
                        int side = sideExact(a, b, p);
                        if (side == 0)
                            return 0;
                        if (b.y < a.y)
                            side = -side;
                        if (side == 1)
                            ++crossings;
                    }
                }
                continue;
            }

            const size_t begin = entry.index * node_size;
            const size_t child_level = entry.level - 1;
            const size_t child_level_begin = level_offsets[child_level];
            const size_t end = std::min(level_offsets[child_level + 1] - child_level_begin, begin + node_size);
            for (size_t child = begin; child < end; ++child)
                if (isStabbed(nodes[child_level_begin + child], p))
                {
                    stack[stack_size] = Entry{0.0, child_level, child};
                    ++stack_size;
                }
        }

        return (crossings & 1) ? 1 : -1;
    }

private:
    struct Leaf
    {
        /// `count` facets: every point is a facet if `step` is 0, every two consecutive points are a segment if it is 1.
        const Point * points = nullptr;
        /// The numbers of the facets in the order of the geometry: `ids[i]`, or `first_id + i` if `ids` is null.
        const UInt32 * ids = nullptr;
        UInt64 first_id = 0;
        UInt32 count = 0;
        UInt32 step = 0;
    };

    struct Entry
    {
        Float64 distance_squared;
        size_t level;
        size_t index;
    };

    /// A tree of 2^32 leaves has 11 levels, and at most `node_size` nodes are added for one that is taken.
    static constexpr size_t stack_capacity = 12 * node_size;

    /// A search can go through a large part of the tree: the ray of `locate` crosses the boxes of all the teeth of
    /// a comb or of a star, and all facets can be as near as the nearest one. So a search counts the nodes that it
    /// opens, and tells of them in batches: a search of a few nodes is left to the loop of the caller.
    static void checkOpenedNodes(size_t opened)
    {
        constexpr size_t batch = 64;
        if ((opened & (batch - 1)) == 0)
            checkInterrupt(batch * node_size);
    }

    Vector<Leaf> leaves;
    /// The points that are not in the geometry as they are needed: the points of a point-like geometry in the order of
    /// the curve, with their numbers in `own_ids`, and the ends of the closing segments of the rings that are not closed.
    /// The leaves refer to them, so the memory is reserved before the first of them is added.
    Vector<Point> own_points;
    Vector<UInt32> own_ids;
    /// The boxes of the nodes: of the leaves (level 0), then of the groups of `node_size` nodes of the previous level.
    Vector<Box> nodes;
    /// The nodes of level `i` are `nodes[level_offsets[i] .. level_offsets[i + 1])`.
    Vector<size_t> level_offsets;
    /// The leaves are already in the order of the curve.
    bool leaves_are_sorted = false;

    static Float64 boxDistanceSquared(const Box & box, const Point & p)
    {
        const Float64 dx = std::max({box.min_corner.x - p.x, 0.0, p.x - box.max_corner.x});
        const Float64 dy = std::max({box.min_corner.y - p.y, 0.0, p.y - box.max_corner.y});
        return dx * dx + dy * dy;
    }

    /// The box has a common point with the ray from the point to the right.
    static bool isStabbed(const Box & box, const Point & p)
    {
        return box.min_corner.y <= p.y && p.y <= box.max_corner.y && box.max_corner.x >= p.x;
    }

    /// The positions on the Hilbert curve of the boxes (`box_of(i)`, `count` of them) with their numbers in the low
    /// halves, sorted: the keys are different, so the order does not depend on the sorting algorithm.
    static Vector<UInt64> sortedKeys(size_t count, const auto & box_of)
    {
        if (count > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many points in a geometry: {}", count);

        Box bounds = emptyBox();
        forEachIndexWithInterrupt(0, count, [&](size_t i) { extend(bounds, box_of(i)); });

        /// The halves of the coordinates are used, so that nothing overflows.
        auto scale_of = [](Float64 min, Float64 max)
        {
            const Float64 half_extent = max * 0.5 - min * 0.5;
            return half_extent > 0 ? 65535.0 / half_extent : 0.0;
        };
        const Float64 scale_x = scale_of(bounds.min_corner.x, bounds.max_corner.x);
        const Float64 scale_y = scale_of(bounds.min_corner.y, bounds.max_corner.y);
        auto cell_of = [](Float64 a, Float64 b, Float64 min, Float64 scale)
        {
            const Float64 value = ((a * 0.25 + b * 0.25) - min * 0.5) * scale;
            /// A NaN (of an overflow) goes to the first cell.
            return value >= 0 ? static_cast<UInt32>(std::min(value, 65535.0)) : 0U;
        };

        Vector<UInt64> keys(count);
        for (size_t i = 0; i < count; ++i)
        {
            checkInterruptAtStep(i);
            const Box box = box_of(i);
            const UInt32 x = cell_of(box.min_corner.x, box.max_corner.x, bounds.min_corner.x, scale_x);
            const UInt32 y = cell_of(box.min_corner.y, box.max_corner.y, bounds.min_corner.y, scale_y);
            keys[i] = (static_cast<UInt64>(hilbertIndex(x, y)) << 32) | i;
        }
        interruptibleSort(keys.begin(), keys.end(), [](UInt64 left, UInt64 right) { return left < right; });
        return keys;
    }

    void addPoints(const GeometryView & geometry)
    {
        const size_t count = pointCount(geometry);
        own_points.reserve(count);
        own_ids.reserve(count);

        if (count <= node_size)
        {
            for (const Part & part : geometry.parts)
                for (size_t i = 0; i < part.size; ++i)
                    own_points.push_back(part.data[i]);
            for (size_t i = 0; i < count; ++i)
                own_ids.push_back(static_cast<UInt32>(i));
        }
        else
        {
            Vector<Point> points;
            points.reserve(count);
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                for (size_t i = 0; i < part.size; ++i)
                {
                    checkInterruptAtStep(i);
                    points.push_back(part.data[i]);
                }
            }

            const Vector<UInt64> keys = sortedKeys(count, [&](size_t i) { return Box(points[i], points[i]); });
            for (size_t i = 0; i < count; ++i)
            {
                checkInterruptAtStep(i);
                const UInt32 id = static_cast<UInt32>(keys[i] & 0xFFFFFFFFULL);
                own_points.push_back(points[id]);
                own_ids.push_back(id);
            }
        }

        leaves.reserve((count + node_size - 1) / node_size);
        for (size_t begin = 0; begin < count; begin += node_size)
        {
            checkInterrupt();
            Leaf leaf;
            leaf.points = own_points.data() + begin;
            leaf.ids = own_ids.data() + begin;
            leaf.count = static_cast<UInt32>(std::min(count - begin, node_size));
            leaf.step = 0;
            leaves.push_back(leaf);
        }
        leaves_are_sorted = true;
    }

    void addLines(const GeometryView & geometry)
    {
        const bool is_areal = geometry.dimension == Dimension::Areal;
        auto is_open_ring = [&](const Part & part)
        {
            return is_areal && part.size > 1 && !(part.data[0] == part.data[part.size - 1]);
        };

        size_t open_rings = 0;
        for (const Part & part : geometry.parts)
            open_rings += is_open_ring(part);
        checkInterruptAfterPass(geometry.parts.size());
        own_points.reserve(2 * open_rings);
        leaves.reserve(pointCount(geometry) / node_size + geometry.parts.size() + open_rings);

        UInt64 id = 0;
        for (const Part & part : geometry.parts)
        {
            checkInterrupt();
            addLine(part.points(), id);
            if (is_open_ring(part))
            {
                own_points.push_back(part.data[part.size - 1]);
                own_points.push_back(part.data[0]);
                addLine(PointsView(own_points.data() + own_points.size() - 2, 2), id);
            }
        }
    }

    /// The leaves of the segments of a line, or of its only point. `id` is the number of its first facet;
    /// it is advanced by the number of the facets.
    void addLine(PointsView line, UInt64 & id)
    {
        if (line.empty())
            return;

        Leaf leaf;
        if (line.size() == 1)
        {
            leaf.points = line.data();
            leaf.first_id = id;
            ++id;
            leaf.count = 1;
            leaf.step = 0;
            leaves.push_back(leaf);
            return;
        }

        const size_t segments = line.size() - 1;
        for (size_t begin = 0; begin < segments; begin += node_size)
        {
            checkInterrupt();
            leaf.points = line.data() + begin;
            leaf.first_id = id + begin;
            leaf.count = static_cast<UInt32>(std::min(segments - begin, node_size));
            leaf.step = 1;
            leaves.push_back(leaf);
        }
        id += segments;
    }

    void build()
    {
        const size_t leaf_count = leaves.size();
        if (leaf_count == 0)
            return;

        nodes.reserve(packedTreeNodeCount(leaf_count, node_size));
        for (const Leaf & leaf : leaves)
        {
            checkInterrupt();
            Box box = emptyBox();
            const size_t points = leaf.count + leaf.step;
            for (size_t i = 0; i < points; ++i)
                extend(box, leaf.points[i]);
            nodes.push_back(box);
        }

        if (!leaves_are_sorted && leaf_count > node_size)
        {
            const Vector<UInt64> keys = sortedKeys(leaf_count, [&](size_t i) { return nodes[i]; });
            Vector<Leaf> sorted_leaves(leaf_count);
            Vector<Box> sorted_nodes;
            sorted_nodes.reserve(nodes.capacity());
            for (size_t i = 0; i < leaf_count; ++i)
            {
                checkInterruptAtStep(i);
                const size_t from = keys[i] & 0xFFFFFFFFULL;
                sorted_leaves[i] = leaves[from];
                sorted_nodes.push_back(nodes[from]);
            }
            leaves.swap(sorted_leaves);
            nodes.swap(sorted_nodes);
        }

        level_offsets.push_back(0);
        size_t level_begin = 0;
        size_t level_count = leaf_count;
        while (level_count > 1)
        {
            level_offsets.push_back(nodes.size());
            const size_t next_count = (level_count + node_size - 1) / node_size;
            for (size_t i = 0; i < next_count; ++i)
            {
                checkInterrupt();
                Box box = emptyBox();
                const size_t end = std::min(level_count, (i + 1) * node_size);
                for (size_t child = i * node_size; child < end; ++child)
                    extend(box, nodes[level_begin + child]);
                nodes.push_back(box);
            }
            level_begin = level_offsets.back();
            level_count = next_count;
        }
        level_offsets.push_back(nodes.size());
    }
};


/// A square cell of the search: its center, the half of its side, the distance of the center
/// (negative if the center is outside), and the largest distance a point of the cell can have.
struct Cell
{
    Float64 x = 0;
    Float64 y = 0;
    Float64 half_side = 0;
    Float64 distance = 0;
    Float64 max_distance = 0;

    Cell(Float64 x_, Float64 y_, Float64 half_side_, Float64 distance_)
        : x(x_), y(y_), half_side(half_side_), distance(distance_), max_distance(distance_ + half_side_ * std::numbers::sqrt2)
    {
    }
};

/** The queue of the cells: the cell with the largest `max_distance` is taken first.
  *
  * It is a binary heap whose operations are fixed here (and not the ones of the standard library, which differ
  * between the implementations): which of the cells with equal `max_distance` is taken first decides which of the
  * equally good centers is found, and this heap takes them in the order in which PostGIS (GEOS built with libstdc++) does:
  * a new cell rises while its parent is less; when the top is taken, the hole goes down to the bottom by the larger child
  * (the right one if they are equal), and the last cell is put into the hole and rises.
  */
class CellQueue
{
public:
    [[nodiscard]] bool empty() const { return cells.empty(); }

    void push(const Cell & cell)
    {
        cells.push_back(cell);
        rise(cells.size() - 1, cell);
    }

    Cell pop()
    {
        const Cell top = cells.front();
        const Cell last = cells.back();
        cells.pop_back();
        const size_t count = cells.size();
        if (count == 0)
            return top;

        size_t hole = 0;
        while (true)
        {
            const size_t left = 2 * hole + 1;
            if (left >= count)
                break;
            const size_t right = left + 1;
            size_t child = left;
            if (right < count && !(cells[right].max_distance < cells[left].max_distance))
                child = right;
            cells[hole] = cells[child];
            hole = child;
        }
        rise(hole, last);
        return top;
    }

private:
    Vector<Cell> cells;

    void rise(size_t hole, const Cell & cell)
    {
        while (hole > 0)
        {
            const size_t parent = (hole - 1) / 2;
            if (!(cells[parent].max_distance < cell.max_distance))
                break;
            cells[hole] = cells[parent];
            hole = parent;
        }
        cells[hole] = cell;
    }
};

/// The limit of the number of the cells taken from the queue, as in JTS: 2000 + 2000 * max(1, floor(ln(n))), where `n` is
/// the number of the cells of the size of the tolerance along the diagonal of the bounding box.
///
/// The logarithm is limited by 50, so the limit is at most 102000 cells (and the queue has at most four new cells
/// for every cell taken): a tolerance that is e^50 times less than the diagonal is far below the distance between
/// adjacent `Float64` coordinates, and the search ends by itself much earlier unless the geometry has
/// a continuum of equally good centers. JTS and PostGIS have no such limit.
///
/// The logarithm is found by multiplication (not by `std::log`, whose last bit may differ between the platforms).
size_t maximumIterations(Float64 diagonal, Float64 tolerance)
{
    constexpr size_t max_factor = 50;
    constexpr Float64 e = std::numbers::e;

    const Float64 cells = diagonal / tolerance;
    size_t factor = 0;
    Float64 power = e;
    while (factor < max_factor && cells >= power)
    {
        ++factor;
        power *= e;
    }
    return 2000 + 2000 * std::max<size_t>(1, factor);
}

Point firstPoint(const GeometryView & geometry)
{
    for (const Part & part : geometry.parts)
        if (part.size != 0)
            return part.data[0];
    return Point();
}

/// The first point of the first of the geometries that has one.
Point firstPoint(std::span<const GeometryView> geometries)
{
    for (const GeometryView & geometry : geometries)
    {
        checkInterrupt();
        if (!isEmpty(geometry))
            return firstPoint(geometry);
    }
    return Point();
}

Box boundsOf(const GeometryView & geometry, bool only_exterior_rings)
{
    Box box = emptyBox();
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        if (only_exterior_rings && !part.starts_polygon)
            continue;
        forEachWithInterrupt(part.points(), [&](const Point & point) { extend(box, point); });
    }
    return box;
}

/// The largest and the smallest numbers of single precision that are not greater and not less than the value,
/// within the range of single precision.
Float64 roundDownToFloat32(Float64 value)
{
    constexpr Float64 max = static_cast<Float64>(std::numeric_limits<Float32>::max());
    if (value > max)
        return max;
    if (value <= -max)
        return -max;
    const Float32 rounded = static_cast<Float32>(value);
    if (static_cast<Float64>(rounded) <= value)
        return static_cast<Float64>(rounded);
    return static_cast<Float64>(std::nextafter(rounded, -std::numeric_limits<Float32>::max()));
}

Float64 roundUpToFloat32(Float64 value)
{
    constexpr Float64 max = static_cast<Float64>(std::numeric_limits<Float32>::max());
    if (value >= max)
        return max;
    if (value < -max)
        return -max;
    const Float32 rounded = static_cast<Float32>(value);
    if (static_cast<Float64>(rounded) >= value)
        return static_cast<Float64>(rounded);
    return static_cast<Float64>(std::nextafter(rounded, std::numeric_limits<Float32>::max()));
}

/// The tolerance PostGIS uses when none is given: the larger side of the bounding box of the geometry divided by 1000.
/// The box is the one PostGIS keeps with a geometry: of the exterior rings only, if the geometry is areal (a hole that
/// is not inside its exterior ring does not count), in single precision, rounded outwards. So the tolerance of
/// a geometry whose coordinates are not numbers of single precision is a little larger than of its exact box,
/// and it is not zero even for one point; and it is zero for coordinates that are all beyond the range of single precision.
Float64 defaultTolerance(std::span<const GeometryView> geometries)
{
    /// The box of a collection is the box of the boxes of its members.
    Box box = emptyBox();
    for (const GeometryView & geometry : geometries)
    {
        checkInterrupt();
        if (!isEmpty(geometry))
            extend(box, boundsOf(geometry, geometry.dimension == Dimension::Areal));
    }
    const Float64 width = roundUpToFloat32(box.max_corner.x) - roundDownToFloat32(box.min_corner.x);
    const Float64 height = roundUpToFloat32(box.max_corner.y) - roundDownToFloat32(box.min_corner.y);
    return std::max(width, height) / 1000;
}

Float64 diagonalOf(const Box & box)
{
    const Float64 width = box.max_corner.x - box.min_corner.x;
    const Float64 height = box.max_corner.y - box.min_corner.y;
    return std::sqrt(width * width + height * height);
}

/// The area of a ring with a sign: positive for a clockwise ring (as JTS `Area.ofRingSigned`).
Float64 signedRingArea(PointsView ring)
{
    const size_t n = ring.size();
    if (n < 3)
        return 0.0;

    const Float64 x0 = ring[0].x;
    Float64 sum = 0.0;
    forEachIndexWithInterrupt(1, n - 1, [&](size_t i) { sum += (ring[i].x - x0) * (ring[i - 1].y - ring[i + 1].y); });
    return sum / 2.0;
}

/// The area of polygons: the areas of the exterior rings minus the areas of the holes.
Float64 polygonalArea(const GeometryView & geometry)
{
    Float64 area = 0.0;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        const Float64 ring_area = std::fabs(signedRingArea(part.points()));
        if (part.starts_polygon)
            area += ring_area;
        else
            area -= ring_area;
    }
    return area;
}

/// The first cell of the search: the bounding box made square around its center.
void pushInitialCell(const Box & box, CellQueue & queue, const auto & distance_at)
{
    const Float64 size = std::max(box.max_corner.x - box.min_corner.x, box.max_corner.y - box.min_corner.y);
    if (size == 0)
        return;

    const Float64 x = (box.min_corner.x + box.max_corner.x) / 2.0;
    const Float64 y = (box.min_corner.y + box.max_corner.y) / 2.0;
    queue.push(Cell(x, y, size / 2.0, distance_at(x, y)));
}

void pushQuarters(const Cell & cell, CellQueue & queue, const auto & distance_at)
{
    const Float64 h = cell.half_side / 2;
    queue.push(Cell(cell.x - h, cell.y - h, h, distance_at(cell.x - h, cell.y - h)));
    queue.push(Cell(cell.x + h, cell.y - h, h, distance_at(cell.x + h, cell.y - h)));
    queue.push(Cell(cell.x - h, cell.y + h, h, distance_at(cell.x - h, cell.y + h)));
    queue.push(Cell(cell.x + h, cell.y + h, h, distance_at(cell.x + h, cell.y + h)));
}


/// A point inside polygons, found as JTS `InteriorPointArea` does: for every polygon, the middle of the widest
/// section of the polygon by a horizontal line that passes between its vertices near the middle of its height;
/// of the polygons, the one with the widest section. It is the first candidate of the search.
Point interiorPointOfPolygons(const GeometryView & geometry)
{
    Point result = firstPoint(geometry);
    Float64 max_width = -1;
    Vector<Float64> crossings;

    const auto & parts = geometry.parts;
    size_t begin = 0;
    while (begin < parts.size())
    {
        checkInterrupt();
        size_t end = begin + 1;
        while (end < parts.size() && !parts[end].starts_polygon)
            ++end;

        const Part & shell = parts[begin];
        bool is_empty = true;
        for (size_t i = begin; i < end; ++i)
            is_empty &= parts[i].size == 0;
        checkInterruptAfterPass(end - begin);

        if (!is_empty)
        {
            /// The line: in the middle between the vertices that are the nearest to the middle of the height
            /// from below and from above.
            Float64 high = -infinity;
            Float64 low = infinity;
            forEachIndexWithInterrupt(0, shell.size, [&](size_t i)
            {
                high = std::max(high, shell.data[i].y);
                low = std::min(low, shell.data[i].y);
            });
            const Float64 middle = (low + high) / 2.0;
            for (size_t ring = begin; ring < end; ++ring)
            {
                checkInterrupt();
                for (size_t i = 0; i < parts[ring].size; ++i)
                {
                    checkInterruptAtStep(i);
                    const Float64 y = parts[ring].data[i].y;
                    if (y <= middle)
                        low = std::max(low, y);
                    else if (y < high)
                        high = y;
                }
            }
            const Float64 scan_y = (high + low) / 2.0;

            Point point = shell.size != 0 ? shell.data[0] : firstPoint(geometry);
            Float64 width = 0;

            crossings.clear();
            for (size_t ring = begin; ring < end; ++ring)
            {
                checkInterrupt();
                const Part & part = parts[ring];
                if (part.size == 0)
                    continue;

                Float64 ring_low = infinity;
                Float64 ring_high = -infinity;
                forEachIndexWithInterrupt(0, part.size, [&](size_t i)
                {
                    ring_low = std::min(ring_low, part.data[i].y);
                    ring_high = std::max(ring_high, part.data[i].y);
                });
                if (scan_y < ring_low || scan_y > ring_high)
                    continue;

                for (size_t i = 1; i < part.size; ++i)
                {
                    checkInterruptAtStep(i);
                    const Point & p0 = part.data[i - 1];
                    const Point & p1 = part.data[i];
                    if ((p0.y > scan_y && p1.y > scan_y) || (p0.y < scan_y && p1.y < scan_y))
                        continue;

                    /// A horizontal edge is not counted; an edge that touches the line is counted if it is above the line.
                    if (p0.y == p1.y || (p0.y == scan_y && p1.y < scan_y) || (p1.y == scan_y && p0.y < scan_y))
                        continue;

                    if (p0.x == p1.x)
                        crossings.push_back(p0.x);
                    else
                    {
                        const Float64 slope = (p1.y - p0.y) / (p1.x - p0.x);
                        crossings.push_back(p0.x + (scan_y - p0.y) / slope);
                    }
                }
            }

            /// A ring of millions of points can cross the line as many times.
            interruptibleSort(crossings.begin(), crossings.end(), [](Float64 left, Float64 right) { return left < right; });
            for (size_t i = 0; i + 1 < crossings.size(); i += 2)
            {
                checkInterruptAtStep(i / 2);
                const Float64 section = crossings[i + 1] - crossings[i];
                if (section > width)
                {
                    width = section;
                    point = Point((crossings[i] + crossings[i + 1]) / 2.0, scan_y);
                }
            }

            if (width > max_width)
            {
                max_width = width;
                result = point;
            }
        }

        begin = end;
    }
    return result;
}

/// The centroid of a geometry, or of the members of a collection, as JTS `Centroid` calculates it: of the areas
/// if there is an area, otherwise of the lines if they have a length, otherwise of the points. It is the first
/// candidate of the search of the largest empty circle.
Point centroidOf(std::span<const GeometryView> geometries)
{
    Float64 area_sum = 0;
    Float64 area_x = 0;
    Float64 area_y = 0;
    Float64 length_sum = 0;
    Float64 line_x = 0;
    Float64 line_y = 0;
    size_t point_count = 0;
    Float64 point_x = 0;
    Float64 point_y = 0;

    auto add_point = [&](const Point & p)
    {
        ++point_count;
        point_x += p.x;
        point_y += p.y;
    };

    auto add_line = [&](PointsView points)
    {
        Float64 line_length = 0;
        for (size_t i = 0; i + 1 < points.size(); ++i)
        {
            checkInterruptAtStep(i);
            const Float64 segment_length = pointDistance(points[i], points[i + 1]);
            if (segment_length == 0.0)
                continue;
            line_length += segment_length;
            line_x += segment_length * ((points[i].x + points[i + 1].x) / 2);
            line_y += segment_length * ((points[i].y + points[i + 1].y) / 2);
        }
        length_sum += line_length;
        if (line_length == 0.0 && !points.empty())
            add_point(points[0]);
    };

    Point base;
    for (const GeometryView & geometry : geometries)
    {
        for (const Part & part : geometry.parts)
        {
            checkInterrupt();
            if (part.size == 0)
                continue;

            const PointsView points = part.points();
            if (geometry.dimension == Dimension::Pointlike)
            {
                forEachWithInterrupt(points, [&](const Point & p) { add_point(p); });
            }
            else if (geometry.dimension == Dimension::Linear)
            {
                add_line(points);
            }
            else
            {
                /// The triangles of the rings of a polygon have the common vertex: the first point of its exterior ring.
                /// A clockwise exterior ring and a counterclockwise hole are counted with the plus sign.
                if (part.starts_polygon)
                    base = points[0];
                const bool is_clockwise = !(signedRingArea(points) < 0);
                const Float64 sign = (is_clockwise == part.starts_polygon) ? 1.0 : -1.0;
                for (size_t i = 0; i + 1 < points.size(); ++i)
                {
                    checkInterruptAtStep(i);
                    const Point & p1 = points[i];
                    const Point & p2 = points[i + 1];
                    const Float64 doubled_area = (p1.x - base.x) * (p2.y - base.y) - (p2.x - base.x) * (p1.y - base.y);
                    area_x += sign * doubled_area * (base.x + p1.x + p2.x);
                    area_y += sign * doubled_area * (base.y + p1.y + p2.y);
                    area_sum += sign * doubled_area;
                }
                add_line(points);
            }
        }
    }

    if (std::fabs(area_sum) > 0.0)
        return Point(area_x / 3 / area_sum, area_y / 3 / area_sum);
    if (length_sum > 0.0)
        return Point(line_x / length_sum, line_y / length_sum);
    if (point_count > 0)
        return Point(point_x / static_cast<Float64>(point_count), point_y / static_cast<Float64>(point_count));
    return firstPoint(geometries);
}


/// The incircle of a triangle: the incenter and its projection on the first side (as JTS `ExactMaxInscribedCircle`).
void incircleOfTriangle(PointsView ring, Point & center, Point & nearest)
{
    const Point & a = ring[0];
    const Point & b = ring[1];
    const Point & c = ring[2];
    const Float64 length_ab = pointDistance(a, b);
    const Float64 length_bc = pointDistance(b, c);
    const Float64 length_ca = pointDistance(c, a);
    const Float64 perimeter = length_bc + length_ca + length_ab;
    center.x = (length_bc * a.x + length_ca * b.x + length_ab * c.x) / perimeter;
    center.y = (length_bc * a.y + length_ca * b.y + length_ab * c.y) / perimeter;

    if (center == a || center == b)
    {
        nearest = center;
        return;
    }
    const Float64 dx = b.x - a.x;
    const Float64 dy = b.y - a.y;
    const Float64 factor = ((center.x - a.x) * dx + (center.y - a.y) * dy) / (dx * dx + dy * dy);
    nearest.x = a.x + factor * (b.x - a.x);
    nearest.y = a.y + factor * (b.y - a.y);
}

/// The common direction of the turns of a closed ring of five points if it is convex: 1 if it is counterclockwise,
/// -1 if clockwise, 0 if all its points are on one line; 2 if the ring is not convex.
int orientationOfConvexQuadrilateral(PointsView ring)
{
    int orientation = 0;
    for (size_t i = 0; i < 4; ++i)
    {
        const size_t next = i + 1;
        const size_t after_next = next >= 4 ? 1 : next + 1;
        const int side = sideExact(ring[i], ring[next], ring[after_next]);
        if (side == 0)
            continue;
        if (orientation == 0)
            orientation = side;
        else if (side != orientation)
            return 2;
    }
    return orientation;
}

/// The direction (a unit vector) of the bisector of the angle `prev`, `base`, `next`: the direction from `base` to `prev`
/// turned by the half of the angle to the direction to `next`, where the angle is in (-pi, pi].
/// If the three points are on one line, `base` between the other two, it is the first direction turned counterclockwise
/// by the right angle. It is calculated without trigonometric functions: from the sine and the cosine of the angle
/// by the formulas of the half angle, each in the range where it is exact.
Point bisectorDirection(const Point & prev, const Point & base, const Point & next)
{
    auto unit = [&](const Point & tip)
    {
        const Float64 dx = tip.x - base.x;
        const Float64 dy = tip.y - base.y;
        const Float64 length = std::sqrt(dx * dx + dy * dy);
        /// A point that repeats `base` has the direction of the axis x, as the arctangent of (0, 0) is 0.
        return length > 0 ? Point(dx / length, dy / length) : Point(1, 0);
    };
    const Point a = unit(prev);
    const Point b = unit(next);
    const Float64 cosine = std::clamp(a.x * b.x + a.y * b.y, -1.0, 1.0);
    const Float64 sine = a.x * b.y - a.y * b.x;

    Float64 half_cosine = 0;
    Float64 half_sine = 0;
    if (cosine >= 0)
    {
        half_cosine = std::sqrt((1 + cosine) / 2);
        half_sine = sine / (2 * half_cosine);
    }
    else
    {
        half_sine = std::sqrt((1 - cosine) / 2);
        half_cosine = std::fabs(sine) / (2 * half_sine);
        if (sine < 0)
            half_sine = -half_sine;
    }
    return Point(a.x * half_cosine - a.y * half_sine, a.x * half_sine + a.y * half_cosine);
}

/// The largest circle in a convex quadrilateral (as JTS `ExactMaxInscribedCircle`): its center is a point where the
/// bisectors of two adjacent angles meet. `ring` is closed and has five points; `orientation` is the direction of
/// its turns. Returns false if no such point is found inside the quadrilateral (it can be so only by rounding errors
/// in a quadrilateral that is almost a line).
bool incircleOfConvexQuadrilateral(PointsView ring, int orientation, Point & center, Point & nearest)
{
    /// Clockwise.
    Point points[5];
    for (size_t i = 0; i < 5; ++i)
        points[i] = orientation == 1 ? ring[4 - i] : ring[i];

    Box box = emptyBox();
    for (const Point & point : points)
        extend(box, point);
    const Float64 length = 2 * diagonalOf(box);

    Point directions[4];
    for (size_t i = 0; i < 4; ++i)
        directions[i] = bisectorDirection(points[i == 0 ? 3 : i - 1], points[i], points[i + 1]);

    Float64 max_distance = -1;
    bool found = false;
    for (size_t i = 0; i < 4; ++i)
    {
        const size_t j = (i + 1) % 4;
        const Point & p = points[i];
        const Point & q = points[j];
        const Point & d1 = directions[i];
        const Point & d2 = directions[j];

        /// The point where the two bisectors (segments of `length` from the vertices) meet.
        Point node;
        if (p == q)
            node = p;
        else
        {
            const Float64 denominator = d1.x * d2.y - d1.y * d2.x;
            if (denominator == 0)
                continue;
            const Float64 t = ((q.x - p.x) * d2.y - (q.y - p.y) * d2.x) / denominator;
            const Float64 u = ((q.x - p.x) * d1.y - (q.y - p.y) * d1.x) / denominator;
            if (!(t >= 0 && t <= length && u >= 0 && u <= length))
                continue;
            node = Point(p.x + t * d1.x, p.y + t * d1.y);
        }

        bool is_inside = true;
        for (size_t k = 0; k < 4; ++k)
            is_inside &= sideExact(points[k], points[k + 1], node) != 1;
        if (!is_inside)
            continue;

        Point nearest_of_node;
        Float64 min_distance = -1;
        for (size_t k = 0; k < 4; ++k)
        {
            const Point candidate = closestPointOfSegment(node, points[k], points[k + 1]);
            const Float64 distance = pointDistance(node, candidate);
            if (min_distance < 0 || distance < min_distance)
            {
                min_distance = distance;
                nearest_of_node = candidate;
            }
        }

        if (max_distance < 0 || min_distance > max_distance)
        {
            center = node;
            nearest = nearest_of_node;
            max_distance = min_distance;
            found = true;
        }
    }
    return found;
}

/// The obstacles of the largest empty circle: the facets of one geometry, or of the points, of the lines and
/// of the polygons of a collection, and the inside of the polygons.
class ObstacleTrees
{
public:
    /// `facets` are at most three geometries, whose points and segments are the obstacles: one of them has points.
    /// `areas`, if it is not null, is the areal geometry whose inside is an obstacle too: one of the `facets`,
    /// or another geometry (the union of polygons that overlap: the inside is found by the parity of the rings).
    ObstacleTrees(std::span<const GeometryView> facets, const GeometryView * areas)
    {
        for (const GeometryView & geometry : facets)
        {
            if (isEmpty(geometry))
                continue;
            chassert(count < std::size(trees));
            trees[count].emplace(geometry);
            if (&geometry == areas)
                locator = &*trees[count];
            ++count;
        }
        chassert(count != 0);

        if (areas && !locator && !isEmpty(*areas))
        {
            tree_of_areas.emplace(*areas);
            locator = &*tree_of_areas;
        }
    }

    /// The distance from the point to the obstacles: zero in a polygon and on its rings.
    [[nodiscard]] Float64 distance(const Point & p) const
    {
        if (locator && locator->locate(p) >= 0)
            return 0.0;

        size_t facet = 0;
        Float64 best = trees[0]->distance(p, facet);
        for (size_t i = 1; i < count; ++i)
            best = std::min(best, trees[i]->distance(p, facet));
        return best;
    }

    /// The point of the facets that is the nearest to `p`: of several ones that are equally near, the one
    /// of the first geometry, and in it the first one in its order.
    [[nodiscard]] Point nearestPoint(const Point & p) const
    {
        size_t facet = 0;
        Float64 best = trees[0]->distance(p, facet);
        Point nearest = trees[0]->nearestPoint(p, facet);
        for (size_t i = 1; i < count; ++i)
        {
            const Float64 d = trees[i]->distance(p, facet);
            if (d < best)
            {
                best = d;
                nearest = trees[i]->nearestPoint(p, facet);
            }
        }
        return nearest;
    }

private:
    std::optional<FacetTree> trees[3];
    size_t count = 0;
    std::optional<FacetTree> tree_of_areas;
    const FacetTree * locator = nullptr;
};

/// The search of the largest empty circle (JTS `LargestEmptyCircle`): `obstacles` and `bounds` are the trees of the
/// facets of the obstacles and of the rings of the boundary, `box` is the bounding box of the boundary,
/// `candidate` is the first candidate for the center.
///
/// `tolerance` is not negative. It may be NaN or infinite: then no cell is split, and the result is the better one of
/// the candidate and the center of the box. If it is zero, the search has no steps, and the result is the candidate,
/// even if it is outside the boundary: it is what PostGIS returns.
void searchLargestEmptyCircle(
    const ObstacleTrees & obstacles, const FacetTree & bounds, const Box & box, const Point & candidate,
    Float64 tolerance, Point & center, Point & nearest, Float64 & radius)
{
    /// The distance to the obstacles for a point in the boundary (zero in a polygon that is an obstacle),
    /// minus the distance to the boundary for a point outside it.
    auto distance_at = [&](Float64 x, Float64 y)
    {
        const Point p(x, y);
        size_t facet = 0;
        if (bounds.locate(p) < 0)
            return -bounds.distance(p, facet);
        return obstacles.distance(p);
    };

    CellQueue queue;
    pushInitialCell(box, queue, distance_at);

    Cell farthest(candidate.x, candidate.y, 0, distance_at(candidate.x, candidate.y));

    const size_t max_iterations = tolerance == 0 ? 0 : maximumIterations(diagonalOf(box), tolerance);
    size_t iteration = 0;
    while (!queue.empty() && iteration < max_iterations)
    {
        checkInterrupt();
        ++iteration;
        const Cell cell = queue.pop();
        if (cell.distance > farthest.distance)
            farthest = cell;

        /// A cell is split if a point of it can be a better center: it has a part in the boundary, and that part
        /// can have a point that is farther from the obstacles than the best center so far by more than the tolerance.
        bool split = false;
        if (cell.max_distance < 0)
            split = false;
        else if (cell.distance < 0)
            split = cell.max_distance > tolerance;
        else
            split = cell.max_distance - farthest.distance > tolerance;

        if (split)
            pushQuarters(cell, queue, distance_at);
    }

    center = Point(farthest.x, farthest.y);
    nearest = obstacles.nearestPoint(center);
    radius = pointDistance(center, nearest);
}

/// The largest empty circle of obstacles that are one geometry or the members of a collection, in their order.
/// `facets` and `areas` are the same obstacles for `ObstacleTrees`.
bool largestEmptyCircleOfObstacles(
    std::span<const GeometryView> members, std::span<const GeometryView> facets, const GeometryView * areas, Float64 tolerance,
    const GeometryView * boundary, Point & center, Point & nearest, Float64 & radius)
{
    bool has_points = false;
    for (const GeometryView & member : members)
    {
        checkInterrupt();
        has_points |= !isEmpty(member);
    }
    if (!has_points)
        return false;

    const bool has_boundary = boundary && !isEmpty(*boundary);
    if (has_boundary && (boundary->dimension != Dimension::Areal || !(polygonalArea(*boundary) > 0)))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Boundary geometry must have positive area");

    auto degenerate = [&]
    {
        center = firstPoint(members);
        nearest = center;
        radius = 0;
        return true;
    };

    /// A tolerance that is not positive stands for the default one. The default one is zero if the geometry is in one
    /// point, or if all its coordinates are beyond the range of single precision: then the search has no steps.
    if (tolerance <= 0)
        tolerance = defaultTolerance(members);

    Ring hull;
    Box box = emptyBox();
    if (has_boundary)
        box = boundsOf(*boundary, true);
    else
    {
        /// The convex hull of the obstacles: of polygons only the exterior rings are taken, as in PostGIS.
        if (members.size() == 1)
            convexHull(members[0], hull);
        else
        {
            Geometry points(GeometryType::MultiPoint);
            for (const GeometryView & member : members)
            {
                for (const Part & part : member.parts)
                {
                    checkInterrupt();
                    if (member.dimension != Dimension::Areal || part.starts_polygon)
                        points.add(part.points());
                }
            }
            Vector<Part> parts;
            convexHull(points.view(parts), hull);
        }

        /// The hull of points that are all on one line has four points, the third one equal to the first one.
        if (hull.size() < 4 || (hull.size() == 4 && hull[2] == hull[0]))
            return degenerate();

        forEachWithInterrupt(hull, [&](const Point & point) { extend(box, point); });
    }

    const FacetTree bounds = has_boundary ? FacetTree(*boundary) : FacetTree(PointsView(hull.data(), hull.size()));
    const ObstacleTrees obstacles(facets, areas);

    searchLargestEmptyCircle(obstacles, bounds, box, centroidOf(members), tolerance, center, nearest, radius);
    return true;
}

}


bool maximumInscribedCircle(const GeometryView & geometry, Point & center, Point & nearest, Float64 & radius)
{
    if (isEmpty(geometry))
        return false;

    if (geometry.dimension != Dimension::Areal)
        return largestEmptyCircle(geometry, 0, nullptr, center, nearest, radius);

    if (polygonalArea(geometry) == 0.0)
    {
        center = firstPoint(geometry);
        nearest = center;
        radius = 0;
        return true;
    }

    /// A triangle and a convex quadrilateral are solved exactly, but only if they are given as a polygon
    /// (not as a multi-polygon of one polygon), as in PostGIS.
    if (geometry.type != GeometryType::MultiPolygon && geometry.parts.size() == 1)
    {
        const PointsView ring = geometry.parts[0].points();
        if (ring.size() == 4)
        {
            incircleOfTriangle(ring, center, nearest);
            radius = pointDistance(center, nearest);
            return true;
        }
        if (ring.size() == 5)
        {
            const int orientation = orientationOfConvexQuadrilateral(ring);
            if (orientation == 0)
            {
                center = firstPoint(geometry);
                nearest = center;
                radius = 0;
                return true;
            }
            if (orientation != 2 && incircleOfConvexQuadrilateral(ring, orientation, center, nearest))
            {
                radius = pointDistance(center, nearest);
                return true;
            }
        }
    }

    /// It is zero only if all the coordinates are beyond the range of single precision. PostGIS has an error then
    /// (and it is the right answer: the search with a zero tolerance would never end by itself).
    const Float64 tolerance = defaultTolerance(std::span<const GeometryView>(&geometry, 1));
    if (!(tolerance > 0))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot calculate the maximum inscribed circle: the tolerance of the search, which is derived from the bounding box "
            "of the geometry in single precision, is zero, because all the coordinates are beyond the range of single precision");

    const FacetTree boundary(geometry);

    auto distance_at = [&](Float64 x, Float64 y)
    {
        const Point p(x, y);
        size_t facet = 0;
        const Float64 distance = boundary.distance(p, facet);
        return boundary.locate(p) < 0 ? -distance : distance;
    };

    const Box box = boundsOf(geometry, true);
    CellQueue queue;
    pushInitialCell(box, queue, distance_at);

    const Point candidate = interiorPointOfPolygons(geometry);
    Cell farthest(candidate.x, candidate.y, 0, distance_at(candidate.x, candidate.y));

    const size_t max_iterations = maximumIterations(diagonalOf(box), tolerance);
    size_t iteration = 0;
    while (!queue.empty() && iteration < max_iterations)
    {
        checkInterrupt();
        ++iteration;
        const Cell cell = queue.pop();
        if (cell.distance > farthest.distance)
            farthest = cell;

        /// A cell that cannot have a center better than the best one by the tolerance is not split. The cells are
        /// taken in the order of the largest distance they can have, so no later cell can be much better either;
        /// but the search goes on until the queue is empty, as in PostGIS: a later cell whose center is better
        /// by less than the tolerance still replaces the best one.
        if (cell.max_distance - farthest.distance < tolerance)
            continue;

        pushQuarters(cell, queue, distance_at);
    }

    center = Point(farthest.x, farthest.y);
    size_t facet = 0;
    static_cast<void>(boundary.distance(center, facet));
    nearest = boundary.nearestPoint(center, facet);
    radius = pointDistance(center, nearest);
    return true;
}

bool maximumInscribedCircleCenter(const GeometryView & geometry, Point & result)
{
    Point nearest;
    Float64 radius = 0;
    return maximumInscribedCircle(geometry, result, nearest, radius);
}

bool maximumInscribedCircleNearest(const GeometryView & geometry, Point & result)
{
    Point center;
    Float64 radius = 0;
    return maximumInscribedCircle(geometry, center, result, radius);
}

std::optional<Float64> maximumInscribedCircleRadius(const GeometryView & geometry)
{
    Point center;
    Point nearest;
    Float64 radius = 0;
    maximumInscribedCircle(geometry, center, nearest, radius);
    return radius;
}


bool largestEmptyCircle(
    const GeometryView & geometry, Float64 tolerance, const GeometryView * boundary, Point & center, Point & nearest, Float64 & radius)
{
    const std::span<const GeometryView> obstacles(&geometry, 1);
    return largestEmptyCircleOfObstacles(
        obstacles, obstacles, geometry.dimension == Dimension::Areal ? &geometry : nullptr, tolerance, boundary, center, nearest, radius);
}

bool largestEmptyCircleOfCollection(
    std::span<const GeometryView> members, Float64 tolerance, const GeometryView * boundary, Point & center, Point & nearest,
    Float64 & radius)
{
    /// The points, the lines and the polygons of the members, each as one geometry, in the order of the first members
    /// of them: so of several points that are equally near to the center, the nearest point is one of the dimension
    /// that is the first in the collection.
    Geometry classes[3];
    Vector<Part> parts[3];
    GeometryView facets[3];
    size_t count = 0;
    size_t areal_members = 0;
    const GeometryView * areas = nullptr;
    Vector<GeometryView> of_dimension;
    bool is_taken[3] = {false, false, false};
    auto index_of = [](Dimension dimension) -> size_t
    {
        switch (dimension)
        {
            case Dimension::Pointlike: return 0;
            case Dimension::Linear: return 1;
            case Dimension::Areal: return 2;
        }
        UNREACHABLE();
    };
    for (const GeometryView & first : members)
    {
        checkInterrupt();
        if (is_taken[index_of(first.dimension)] || isEmpty(first))
            continue;
        is_taken[index_of(first.dimension)] = true;

        of_dimension.clear();
        for (const GeometryView & member : members)
        {
            checkInterrupt();
            if (member.dimension == first.dimension && !isEmpty(member))
                pushBackWithInterrupt(of_dimension, member);
        }

        membersOfHighestDimension(of_dimension, classes[count]);
        facets[count] = classes[count].view(parts[count]);
        if (first.dimension == Dimension::Areal)
        {
            areas = &facets[count];
            areal_members = of_dimension.size();
        }
        ++count;
    }

    /// The polygons of a collection can overlap, and the inside of the obstacles is found by the parity of the rings
    /// around a point: so it is the inside of the union of the polygons. The distance is still the one to the rings
    /// as they were given: a ring inside the union is not nearer to a point outside of it than the rings around it.
    Geometry united;
    Vector<Part> united_parts;
    GeometryView united_view;
    if (areal_members > 1)
    {
        unaryUnion(*areas, united);
        united_view = united.view(united_parts);
        areas = &united_view;
    }

    return largestEmptyCircleOfObstacles(
        members, std::span<const GeometryView>(facets, count), areas, tolerance, boundary, center, nearest, radius);
}

bool largestEmptyCircleCenterWithBoundary(const GeometryView & geometry, Float64 tolerance, const GeometryView & boundary, Point & result)
{
    Point nearest;
    Float64 radius = 0;
    return largestEmptyCircle(geometry, tolerance, &boundary, result, nearest, radius);
}

bool largestEmptyCircleCenterWithTolerance(const GeometryView & geometry, Float64 tolerance, Point & result)
{
    Point nearest;
    Float64 radius = 0;
    return largestEmptyCircle(geometry, tolerance, nullptr, result, nearest, radius);
}

bool largestEmptyCircleCenter(const GeometryView & geometry, Point & result)
{
    return largestEmptyCircleCenterWithTolerance(geometry, 0, result);
}

bool largestEmptyCircleNearestWithBoundary(const GeometryView & geometry, Float64 tolerance, const GeometryView & boundary, Point & result)
{
    Point center;
    Float64 radius = 0;
    return largestEmptyCircle(geometry, tolerance, &boundary, center, result, radius);
}

bool largestEmptyCircleNearestWithTolerance(const GeometryView & geometry, Float64 tolerance, Point & result)
{
    Point center;
    Float64 radius = 0;
    return largestEmptyCircle(geometry, tolerance, nullptr, center, result, radius);
}

bool largestEmptyCircleNearest(const GeometryView & geometry, Point & result)
{
    return largestEmptyCircleNearestWithTolerance(geometry, 0, result);
}

std::optional<Float64> largestEmptyCircleRadiusWithBoundary(const GeometryView & geometry, Float64 tolerance, const GeometryView & boundary)
{
    Point center;
    Point nearest;
    Float64 radius = 0;
    largestEmptyCircle(geometry, tolerance, &boundary, center, nearest, radius);
    return radius;
}

std::optional<Float64> largestEmptyCircleRadiusWithTolerance(const GeometryView & geometry, Float64 tolerance)
{
    Point center;
    Point nearest;
    Float64 radius = 0;
    largestEmptyCircle(geometry, tolerance, nullptr, center, nearest, radius);
    return radius;
}

std::optional<Float64> largestEmptyCircleRadius(const GeometryView & geometry)
{
    return largestEmptyCircleRadiusWithTolerance(geometry, 0);
}

}

}
