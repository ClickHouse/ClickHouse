#include <Common/Geometry/DistanceOps.h>

#include <Common/Exception.h>
#include <Common/Geometry/Buffer.h>
#include <Common/Geometry/Centroid.h>
#include <Common/Geometry/ConvexHull.h>
#include <Common/Geometry/InscribedCircle.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/PackedTreeSize.h>
#include <Common/Geometry/Predicates.h>
#include <Common/Geometry/TopologyOverlay.h>
#include <Common/Geometry/TopologyScaling.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstring>
#include <limits>
#include <memory>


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

constexpr Float64 infinity = std::numeric_limits<Float64>::infinity();
constexpr size_t npos = static_cast<size_t>(-1);

/// The distance as PostGIS and GEOS calculate it: the squares can overflow to infinity or underflow to zero.
inline Float64 pointDistance(const Point & a, const Point & b)
{
    const Float64 dx = a.x - b.x;
    const Float64 dy = a.y - b.y;
    return std::sqrt(dx * dx + dy * dy);
}

inline Box segmentBox(const Point & a, const Point & b)
{
    return Box(Point(std::min(a.x, b.x), std::min(a.y, b.y)), Point(std::max(a.x, b.x), std::max(a.y, b.y)));
}

inline Box boxOfPoints(const Point * data, size_t size)
{
    Box box(data[0], data[0]);
    forEachIndexWithInterrupt(1, size, [&](size_t i)
    {
        box.min_corner.x = std::min(box.min_corner.x, data[i].x);
        box.min_corner.y = std::min(box.min_corner.y, data[i].y);
        box.max_corner.x = std::max(box.max_corner.x, data[i].x);
        box.max_corner.y = std::max(box.max_corner.y, data[i].y);
    });
    return box;
}

inline void expandBox(Box & box, const Box & other)
{
    box.min_corner.x = std::min(box.min_corner.x, other.min_corner.x);
    box.min_corner.y = std::min(box.min_corner.y, other.min_corner.y);
    box.max_corner.x = std::max(box.max_corner.x, other.max_corner.x);
    box.max_corner.y = std::max(box.max_corner.y, other.max_corner.y);
}

inline Float64 boxDistanceSquared(const Box & a, const Box & b)
{
    const Float64 dx = std::max({0.0, a.min_corner.x - b.max_corner.x, b.min_corner.x - a.max_corner.x});
    const Float64 dy = std::max({0.0, a.min_corner.y - b.max_corner.y, b.min_corner.y - a.max_corner.y});
    return dx * dx + dy * dy;
}

inline Float64 maxAbsCoordinate(const Box & box)
{
    return std::max({std::fabs(box.min_corner.x), std::fabs(box.min_corner.y), std::fabs(box.max_corner.x), std::fabs(box.max_corner.y)});
}


/** A static tree of boxes, packed bottom-up like `BoxIndex` (sorted by x into slices and by y inside a slice),
  * for the queries of this file: the boxes not farther than a limit from a box, the nearest first,
  * and the boxes that a horizontal ray meets.
  */
class PackedTree
{
public:
    static constexpr size_t node_size = 8;

    /// `box_of(i)` is the box of the item `i` of `count`.
    template <typename BoxOf>
    void build(size_t count, BoxOf && box_of)
    {
        if (count > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many points in a geometry: {}", count);

        nodes.clear();
        ids.clear();
        level_offsets.clear();
        if (count == 0)
            return;

        /// The tree of a line of millions of points: every pass over its items goes in blocks, with a look
        /// at the query between them. The arrays are filled through pointers: they do not move in the passes.
        Vector<Box> boxes;
        resizeWithInterrupt(boxes, count);
        Box * const box_data = boxes.data();
        forEachIndexWithInterrupt(0, count, [&](size_t i) { box_data[i] = box_of(i); });

        /// A NaN (of a coordinate that is NaN, or of infinities of both signs) must not get into the comparisons of the sort.
        auto key = [](Float64 value) { return std::isnan(value) ? 0.0 : value; };
        auto center_x = [&](UInt32 id) { return key(box_data[id].min_corner.x + box_data[id].max_corner.x); };
        auto center_y = [&](UInt32 id) { return key(box_data[id].min_corner.y + box_data[id].max_corner.y); };

        const size_t leaf_count = (count + node_size - 1) / node_size;
        const size_t slice_count = static_cast<size_t>(std::ceil(std::sqrt(static_cast<Float64>(leaf_count))));
        const size_t slice_size = slice_count * node_size;

        /// The items are sorted with their keys next to them, so that a comparison does not go to the boxes.
        struct Keyed
        {
            Float64 key = 0;
            UInt32 id = 0;
        };

        /// Items with equal keys go in the order of their numbers: `std::sort` leaves the order of equal elements
        /// to the implementation, and the tree must be the same with every standard library.
        auto less = [](const Keyed & left, const Keyed & right)
        {
            return left.key < right.key || (left.key == right.key && left.id < right.id);
        };

        Vector<Keyed> keyed;
        resizeWithInterrupt(keyed, count);
        Keyed * const keyed_data = keyed.data();
        forEachIndexWithInterrupt(0, count, [&](size_t i)
        {
            keyed_data[i] = Keyed{center_x(static_cast<UInt32>(i)), static_cast<UInt32>(i)};
        });

        /// No two items are equivalent, so the order does not depend on how the sort is done.
        interruptibleSort(keyed.begin(), keyed.end(), less);
        for (size_t begin = 0; begin < count; begin += slice_size)
        {
            const size_t end = std::min(count, begin + slice_size);
            for (size_t i = begin; i < end; ++i)
                keyed_data[i].key = center_y(keyed_data[i].id);
            interruptibleSort(keyed.begin() + begin, keyed.begin() + end, less);
        }

        resizeWithInterrupt(ids, count);
        UInt32 * const id_data = ids.data();
        forEachIndexWithInterrupt(0, count, [&](size_t i) { id_data[i] = keyed_data[i].id; });

        /// The nodes of all levels: the memory is taken for exactly as many, and they are written through a pointer.
        level_offsets.push_back(0);
        resizeWithInterrupt(nodes, packedTreeNodeCount(count, node_size));
        Box * const node_data = nodes.data();
        forEachIndexWithInterrupt(0, count, [&](size_t i) { node_data[i] = box_data[id_data[i]]; });
        size_t node_count = count;

        size_t level_begin = 0;
        size_t level_count = count;
        while (level_count > 1)
        {
            level_offsets.push_back(node_count);
            const size_t next_count = (level_count + node_size - 1) / node_size;
            forEachIndexWithInterrupt(0, next_count, [&](size_t i)
            {
                const size_t child_begin = level_begin + i * node_size;
                const size_t child_end = std::min(level_begin + level_count, child_begin + node_size);
                Box bound = node_data[child_begin];
                for (size_t child = child_begin + 1; child < child_end; ++child)
                    expandBox(bound, node_data[child]);
                node_data[node_count + i] = bound;
            });
            node_count += next_count;
            level_begin = level_offsets.back();
            level_count = next_count;
        }
        level_offsets.push_back(node_count);
        if (node_count != nodes.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A tree of {} items has {} nodes instead of {}", count, node_count, nodes.size());
    }

    /// Calls `visit(i)` for the items whose boxes are not farther from `query` than the limit (given squared),
    /// the nearest nodes first. `visit` returns the new limit: it can only decrease.
    template <typename Visit>
    void visitNear(const Box & query, Float64 limit_squared, Visit && visit) const
    {
        if (ids.empty())
            return;

        std::array<Entry, stack_capacity> stack;
        size_t stack_size = 0;
        size_t opened = 0;
        const size_t top_level = level_offsets.size() - 2;
        stack[stack_size] = Entry{top_level, 0, boxDistanceSquared(query, nodes[level_offsets[top_level]])};
        ++stack_size;

        while (stack_size != 0)
        {
            --stack_size;
            const Entry entry = stack[stack_size];
            if (!(entry.distance <= limit_squared))
                continue;

            if (entry.level == 0)
            {
                limit_squared = visit(static_cast<size_t>(ids[entry.index]));
                continue;
            }

            const size_t child_level = entry.level - 1;
            const size_t level_begin = level_offsets[child_level];
            const size_t level_count = level_offsets[child_level + 1] - level_begin;
            const size_t begin = entry.index * node_size;
            const size_t end = std::min(level_count, begin + node_size);

            if (stack_size + node_size > stack_capacity)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The tree of boxes is too deep");
            ++opened;
            checkOpenedNodes(opened);

            /// The nearest one is taken first, so that the limit decreases as soon as possible; of the nodes at the same
            /// distance, the first one. Every node is put into its place among the ones before it (there are at most
            /// `node_size` of them) instead of `std::sort` afterwards: that would leave the order of the nodes at the same
            /// distance to the implementation of the standard library.
            const size_t first_new = stack_size;
            for (size_t i = begin; i < end; ++i)
            {
                const Float64 distance = boxDistanceSquared(query, nodes[level_begin + i]);
                if (!(distance <= limit_squared))
                    continue;

                size_t position = stack_size;
                ++stack_size;
                for (; position > first_new && stack[position - 1].distance <= distance; --position)
                    stack[position] = stack[position - 1];
                stack[position] = Entry{child_level, i, distance};
            }
        }
    }

    /// Calls `visit(i)` for the items whose boxes have a point that is not nearer to `query` than the limit (given squared),
    /// the farthest nodes first. `visit` returns the new limit: it can only increase.
    template <typename Visit>
    void visitFar(const Point & query, Float64 limit_squared, Visit && visit) const
    {
        if (ids.empty())
            return;

        auto farthest = [&](const Box & box)
        {
            const Float64 dx = std::max(std::fabs(query.x - box.min_corner.x), std::fabs(query.x - box.max_corner.x));
            const Float64 dy = std::max(std::fabs(query.y - box.min_corner.y), std::fabs(query.y - box.max_corner.y));
            return dx * dx + dy * dy;
        };

        std::array<Entry, stack_capacity> stack;
        size_t stack_size = 0;
        size_t opened = 0;
        const size_t top_level = level_offsets.size() - 2;
        stack[stack_size] = Entry{top_level, 0, farthest(nodes[level_offsets[top_level]])};
        ++stack_size;

        while (stack_size != 0)
        {
            --stack_size;
            const Entry entry = stack[stack_size];
            if (!(entry.distance >= limit_squared))
                continue;

            if (entry.level == 0)
            {
                limit_squared = visit(static_cast<size_t>(ids[entry.index]));
                continue;
            }

            const size_t child_level = entry.level - 1;
            const size_t level_begin = level_offsets[child_level];
            const size_t level_count = level_offsets[child_level + 1] - level_begin;
            const size_t begin = entry.index * node_size;
            const size_t end = std::min(level_count, begin + node_size);

            if (stack_size + node_size > stack_capacity)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The tree of boxes is too deep");
            ++opened;
            checkOpenedNodes(opened);

            /// The farthest one is taken first, so that the limit increases as soon as possible; of the nodes at the same
            /// distance, the first one. They are put into their places one by one, as in `visitNear`.
            const size_t first_new = stack_size;
            for (size_t i = begin; i < end; ++i)
            {
                const Float64 distance = farthest(nodes[level_begin + i]);
                if (!(distance >= limit_squared))
                    continue;

                size_t position = stack_size;
                ++stack_size;
                for (; position > first_new && stack[position - 1].distance >= distance; --position)
                    stack[position] = stack[position - 1];
                stack[position] = Entry{child_level, i, distance};
            }
        }
    }

    /// Calls `visit(i)` for the items whose boxes have a common point with the ray from `(x, y)` to the right.
    template <typename Visit>
    void visitRay(Float64 x, Float64 y, Visit && visit) const
    {
        if (ids.empty())
            return;

        auto meets = [&](const Box & box) { return box.min_corner.y <= y && y <= box.max_corner.y && box.max_corner.x >= x; };

        std::array<Entry, stack_capacity> stack;
        size_t stack_size = 0;
        size_t opened = 0;
        const size_t top_level = level_offsets.size() - 2;
        if (meets(nodes[level_offsets[top_level]]))
        {
            stack[stack_size] = Entry{top_level, 0, 0};
            ++stack_size;
        }

        while (stack_size != 0)
        {
            --stack_size;
            const Entry entry = stack[stack_size];
            if (entry.level == 0)
            {
                visit(static_cast<size_t>(ids[entry.index]));
                continue;
            }

            const size_t child_level = entry.level - 1;
            const size_t level_begin = level_offsets[child_level];
            const size_t level_count = level_offsets[child_level + 1] - level_begin;
            const size_t begin = entry.index * node_size;
            const size_t end = std::min(level_count, begin + node_size);

            if (stack_size + node_size > stack_capacity)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The tree of boxes is too deep");
            ++opened;
            checkOpenedNodes(opened);

            for (size_t i = begin; i < end; ++i)
                if (meets(nodes[level_begin + i]))
                {
                    stack[stack_size] = Entry{child_level, i, 0};
                    ++stack_size;
                }
        }
    }

private:
    struct Entry
    {
        size_t level = 0;
        size_t index = 0;
        Float64 distance = 0;
    };

    /// A node pushes at most `node_size` children and one of them is expanded next; 2^32 items make 11 levels.
    static constexpr size_t stack_capacity = 128;

    /// A visit that cannot leave anything out goes through the whole tree: all items are as near as the nearest one
    /// (equal points, the points of a circle around the query) or as far as the farthest one. So a visit counts
    /// the nodes that it opens, and tells of them in batches: a visit of a few nodes is left to the loop of the caller.
    static void checkOpenedNodes(size_t opened)
    {
        constexpr size_t batch = 64;
        if ((opened & (batch - 1)) == 0)
            checkInterrupt(batch * node_size);
    }

    Vector<Box> nodes;
    Vector<UInt32> ids;
    /// The nodes of level `i` are `nodes[level_offsets[i] .. level_offsets[i + 1])`; level 0 is the items.
    Vector<size_t> level_offsets;
};


/// A line, a ring or a set of points of a geometry: what the points and the segments of the other geometry are compared with.
struct Chain
{
    const Point * data = nullptr;
    size_t size = 0;
    /// The elements are the points themselves (a multi-point, or a line of one point); otherwise they are the segments.
    bool is_points = false;
    Box box;

    /// The tree is built when the elements have been compared one by one for long enough.
    PackedTree tree;
    bool has_tree = false;
    size_t compared = 0;

    /// By measurement: a search of a kept polygon with the tree takes the time of the search of its segments one by one
    /// at about 24 segments, 85 % of it at 32 and half of it at 100; with 16 segments the tree is slower.
    static constexpr size_t min_size_for_tree = 32;
    static constexpr size_t scans_before_tree = 8;

    [[nodiscard]] size_t elementCount() const { return is_points ? size : size - 1; }

    [[nodiscard]] Box elementBox(size_t index) const
    {
        return is_points ? Box(data[index], data[index]) : segmentBox(data[index], data[index + 1]);
    }

    /// Returns whether there is the tree. Counts one more scan of all elements if there is none.
    bool useTree()
    {
        if (has_tree)
            return true;

        const size_t count = elementCount();
        if (count >= min_size_for_tree && compared >= scans_before_tree * count)
        {
            tree.build(count, [&](size_t index) { return elementBox(index); });
            has_tree = true;
            return true;
        }

        compared += count;
        return false;
    }
};

enum class UnitKind : UInt8
{
    Points,
    Line,
    Polygon,
};

/// An element of a geometry in the search of PostGIS: all points of a multi-point (they are taken one by one),
/// a line, or a polygon (the chains are its rings, the exterior one first).
struct Unit
{
    UnitKind kind = UnitKind::Points;
    size_t chain_begin = 0;
    size_t chain_end = 0;
    Box box;
};

/// The chains and the elements of a geometry. It can be made for one geometry after another:
/// the memory, also the one of the trees, is kept.
struct Prepared
{
    /// Only the first `chain_count` of them are of the geometry: the other ones keep their memory.
    Vector<Chain> chains;
    size_t chain_count = 0;
    Vector<Unit> units;
    Float64 max_abs = 0;

    Prepared() = default;
    explicit Prepared(const GeometryView & geometry) { assign(geometry); }

    void assign(const GeometryView & geometry)
    {
        chain_count = 0;
        units.clear();
        max_abs = 0;
        chains.reserve(geometry.parts.size());

        auto add_chain = [&](const Part & part, bool is_points)
        {
            /// A geometry can have millions of lines or rings.
            checkInterrupt();
            if (chain_count == chains.size())
            {
                growIfFullWithInterrupt(chains);
                chains.emplace_back();
            }
            Chain & chain = chains[chain_count];
            ++chain_count;
            chain.data = part.data;
            chain.size = part.size;
            /// A line or a ring of one point has no segments: it is a point.
            chain.is_points = is_points || part.size == 1;
            chain.box = boxOfPoints(part.data, part.size);
            chain.has_tree = false;
            chain.compared = 0;
            max_abs = std::max(max_abs, maxAbsCoordinate(chain.box));
        };

        if (geometry.dimension == Dimension::Areal)
        {
            size_t index = 0;
            const size_t part_count = geometry.parts.size();
            while (index < part_count)
            {
                size_t end = index + 1;
                while (end < part_count && !geometry.parts[end].starts_polygon)
                    ++end;

                /// A polygon without the exterior ring is empty.
                if (geometry.parts[index].size != 0)
                {
                    Unit unit;
                    unit.kind = UnitKind::Polygon;
                    unit.chain_begin = chain_count;
                    for (size_t i = index; i < end; ++i)
                        if (geometry.parts[i].size != 0)
                            add_chain(geometry.parts[i], false);
                    unit.chain_end = chain_count;
                    unit.box = chains[unit.chain_begin].box;
                    units.push_back(unit);
                }
                index = end;
            }
        }
        else
        {
            const bool is_points = geometry.dimension == Dimension::Pointlike;
            for (const Part & part : geometry.parts)
            {
                if (part.size == 0)
                    continue;
                Unit unit;
                unit.chain_begin = chain_count;
                add_chain(part, is_points);
                unit.chain_end = chain_count;
                const Chain & chain = chains[unit.chain_begin];
                unit.kind = chain.is_points ? UnitKind::Points : UnitKind::Line;
                unit.box = chain.box;
                units.push_back(unit);
            }
        }
    }

    [[nodiscard]] std::span<Chain> usedChains() { return std::span<Chain>(chains.data(), chain_count); }

    [[nodiscard]] bool empty() const { return units.empty(); }
};

/// How the distance from a point to the inside of a segment is calculated. The results differ in the last bits,
/// and that decides which of two pairs at the same distance is found first.
enum class SegmentMeasure : UInt8
{
    /// From the area of the triangle (the cross product), as PostGIS does. The nearest point is not calculated.
    Cross,
    /// The same, and the nearest point, which is the projection.
    CrossAndPoint,
    /// The distance to the projection, as JTS does: for the Hausdorff distance, which PostGIS takes from GEOS.
    Projection,
};

/// The state of the search of the nearest points.
struct Search
{
    Float64 best = infinity;
    /// The points of the first and of the second geometry at the distance `best`.
    Point first;
    Point second;

    /// The search stops when the distance is not greater than this.
    Float64 threshold = 0;
    SegmentMeasure measure = SegmentMeasure::CrossAndPoint;
    /// The calculated distance to an element can be less than the distance to its box by the rounding errors.
    Float64 slack = 0;

    [[nodiscard]] bool done() const { return best <= threshold; }

    [[nodiscard]] Float64 limitSquared(Float64 distance) const
    {
        if (distance == infinity)
            return infinity;
        const Float64 limit = distance + slack;
        return limit * limit;
    }
};

struct Candidate
{
    Float64 distance = infinity;
    Point on_query;
    Point on_element;
};

/// The distance from `p` to the segment `(a, b)` and the nearest point of the segment. By the formulas of PostGIS
/// the point is the projection, but the distance to the inside of the segment is calculated from the area of
/// the triangle, not as the distance to that point: so the pairs are compared by the same numbers
/// whether the points are needed or not.
inline Float64 pointSegment(const Point & p, const Point & a, const Point & b, SegmentMeasure measure, Point & nearest)
{
    const Float64 dx = b.x - a.x;
    const Float64 dy = b.y - a.y;
    const Float64 length_squared = dx * dx + dy * dy;
    if (length_squared == 0)
    {
        nearest = a;
        return pointDistance(p, a);
    }

    const Float64 r = ((p.x - a.x) * dx + (p.y - a.y) * dy) / length_squared;
    if (r < 0)
    {
        nearest = a;
        return pointDistance(p, a);
    }
    if (r > 1)
    {
        nearest = b;
        return pointDistance(p, b);
    }

    if (measure != SegmentMeasure::Cross)
        nearest = Point(a.x + r * dx, a.y + r * dy);
    if (measure == SegmentMeasure::Projection)
        return pointDistance(p, nearest);

    /// The distance to the inside of a horizontal or of a vertical segment is the difference of one coordinate.
    /// It is exact, while the formula below has rounding errors: a point at the distance 0.1 from such a segment
    /// would be at 0.10000000000000002, and not within 0.1 of it. PostGIS returns the exact distance there as well.
    if (dy == 0)
        return std::fabs(p.y - a.y);
    if (dx == 0)
        return std::fabs(p.x - a.x);

    const Float64 s = ((a.y - p.y) * dx - (a.x - p.x) * dy) / length_squared;
    return std::fabs(s) * std::sqrt(length_squared);
}

/// The nearest points of the segments `(a, b)` (it is the one of the query) and `(c, d)`, as PostGIS finds them.
inline void segmentSegment(const Point & a, const Point & b, const Point & c, const Point & d, SegmentMeasure measure, Candidate & res)
{
    if (a == b)
    {
        res.distance = pointSegment(a, c, d, measure, res.on_element);
        res.on_query = a;
        return;
    }
    if (c == d)
    {
        res.distance = pointSegment(c, a, b, measure, res.on_query);
        res.on_element = c;
        return;
    }

    const Float64 r_top = (a.y - c.y) * (d.x - c.x) - (a.x - c.x) * (d.y - c.y);
    const Float64 r_bottom = (b.x - a.x) * (d.y - c.y) - (b.y - a.y) * (d.x - c.x);
    const Float64 s_top = (a.y - c.y) * (b.x - a.x) - (a.x - c.x) * (b.y - a.y);

    if (r_bottom != 0)
    {
        const Float64 r = r_top / r_bottom;
        const Float64 s = s_top / r_bottom;
        if (r >= 0 && r <= 1 && s >= 0 && s <= 1)
        {
            /// The segments cross. The point is calculated on the first segment; an end of a segment is taken as it is.
            Point point;
            if (r == 0)
                point = a;
            else if (r == 1)
                point = b;
            else if (s == 0)
                point = c;
            else if (s == 1)
                point = d;
            else
                point = Point(a.x + r * (b.x - a.x), a.y + r * (b.y - a.y));
            res.distance = 0;
            res.on_query = point;
            res.on_element = point;
            return;
        }
    }

    /// The segments do not cross (or are parallel): the nearest of the four ends, in this order.
    Point nearest;
    res.distance = infinity;

    Float64 distance = pointSegment(a, c, d, measure, nearest);
    if (distance < res.distance)
    {
        res.distance = distance;
        res.on_query = a;
        res.on_element = nearest;
    }
    distance = pointSegment(b, c, d, measure, nearest);
    if (distance < res.distance)
    {
        res.distance = distance;
        res.on_query = b;
        res.on_element = nearest;
    }
    distance = pointSegment(c, a, b, measure, nearest);
    if (distance < res.distance)
    {
        res.distance = distance;
        res.on_query = nearest;
        res.on_element = c;
    }
    distance = pointSegment(d, a, b, measure, nearest);
    if (distance < res.distance)
    {
        res.distance = distance;
        res.on_query = nearest;
        res.on_element = d;
    }
}

/// A point or a segment of one geometry that is compared with the elements of a chain of the other one.
struct Query
{
    Point a;
    Point b;
    bool is_point = true;
    Box box;

    explicit Query(const Point & point) : a(point), b(point), box(point, point) {}

    Query(const Chain & chain, size_t index)
        : a(chain.data[index])
        , b(chain.is_points ? chain.data[index] : chain.data[index + 1])
        , is_point(chain.is_points)
        , box(chain.elementBox(index))
    {
    }
};

inline void comparePair(const Query & query, const Chain & chain, size_t index, SegmentMeasure measure, Candidate & res)
{
    if (chain.is_points)
    {
        const Point & point = chain.data[index];
        res.on_element = point;
        if (query.is_point)
        {
            res.on_query = query.a;
            res.distance = pointDistance(query.a, point);
        }
        else
            res.distance = pointSegment(point, query.a, query.b, measure, res.on_query);
    }
    else if (query.is_point)
    {
        res.on_query = query.a;
        res.distance = pointSegment(query.a, chain.data[index], chain.data[index + 1], measure, res.on_element);
    }
    else
        segmentSegment(query.a, query.b, chain.data[index], chain.data[index + 1], measure, res);
}

/// Compares the query with the elements of the chain in their order and keeps the first of the nearest ones,
/// if it is nearer than what has been found before, as the loop of PostGIS does. With the tree the elements are visited
/// in another order, so of the elements at the same distance the one with the least index is kept.
/// `compare(index, candidate)` returns false for an element that is not taken into account.
template <typename Compare>
void scanChain(const Box & query_box, Chain & chain, bool query_is_first, Search & search, Compare && compare)
{
    /// A geometry of many parts has many chains, and a query goes through all of them: a chain that is far
    /// from the query is a step too.
    checkInterrupt();
    const size_t count = chain.elementCount();
    if (count == 0 || !(boxDistanceSquared(query_box, chain.box) <= search.limitSquared(search.best)))
        return;

    Float64 best = search.best;
    size_t best_index = npos;
    Candidate best_candidate;
    Candidate candidate;

    auto consider = [&](size_t index)
    {
        if (!compare(index, candidate))
            return;
        if (candidate.distance < best || (candidate.distance == best && best_index != npos && index < best_index))
        {
            best = candidate.distance;
            best_index = index;
            best_candidate = candidate;
        }
    };

    if (chain.useTree())
    {
        chain.tree.visitNear(query_box, search.limitSquared(best), [&](size_t index)
        {
            consider(index);
            return search.limitSquared(best);
        });
    }
    else
    {
        /// The steps are counted here, but a chain of millions of elements is a long loop by itself.
        checkInterrupt(count);
        size_t considered = 0;
        for (size_t index = 0; index < count; ++index)
        {
            if (best != infinity)
            {
                /// An element whose box is farther than what has been found is not nearer: that is known without
                /// the divisions and the square root that its distance takes. The run of such elements is a loop
                /// of its own, with nothing called in it: what it compares with stays in the registers.
                /// A run of millions of them is gone through in blocks, with a look at the query between them.
                const Float64 limit_squared = search.limitSquared(best);
                const bool is_points = chain.is_points;
                const Point * const data = chain.data;
                index = findIndexInCountedLoop(index, count, [&](size_t i)
                {
                    const Box box = is_points ? Box(data[i], data[i]) : segmentBox(data[i], data[i + 1]);
                    return boxDistanceSquared(query_box, box) <= limit_squared;
                });
                if (index == count)
                    break;
            }
            /// The elements that are compared can be millions too: all the segments of a circle around a point.
            checkInterruptAtStep(considered);
            ++considered;
            consider(index);
            if (best <= search.threshold)
                break;
        }
    }

    if (best_index != npos)
    {
        search.best = best;
        search.first = query_is_first ? best_candidate.on_query : best_candidate.on_element;
        search.second = query_is_first ? best_candidate.on_element : best_candidate.on_query;
    }
}

inline void scanChain(const Query & query, Chain & chain, bool query_is_first, Search & search)
{
    scanChain(query.box, chain, query_is_first, search, [&](size_t index, Candidate & candidate)
    {
        comparePair(query, chain, index, search.measure, candidate);
        return true;
    });
}

/// Every element of `outer` in its order against `inner`.
void scanChains(Chain & outer, Chain & inner, bool outer_is_first, Search & search)
{
    const size_t count = outer.elementCount();
    for (size_t index = 0; index < count; ++index)
    {
        scanChain(Query(outer, index), inner, outer_is_first, search);
        if (search.done())
            return;
    }
}

/// 1 if the point is inside the ring, 0 if it is on the ring, -1 if it is outside: by the winding number,
/// with the exact sign of the side.
int pointInRing(const Point & point, Chain & ring)
{
    if (ring.is_points)
        return ring.data[0] == point ? 0 : -1;

    /// A polygon of many holes: a point is compared with the box of every one of them.
    checkInterrupt();
    if (!coveredBy(point, ring.box))
        return -1;

    int winding = 0;
    bool on_boundary = false;
    auto pass = [&](size_t index)
    {
        const Point & a = ring.data[index];
        const Point & b = ring.data[index + 1];

        if (coveredBy(point, segmentBox(a, b)) && sideExact(a, b, point) == 0)
        {
            on_boundary = true;
            return;
        }

        if (a.y <= point.y)
        {
            if (b.y > point.y && sideExact(a, b, point) > 0)
                ++winding;
        }
        else if (b.y <= point.y && sideExact(a, b, point) < 0)
            --winding;
    };

    if (ring.useTree())
        ring.tree.visitRay(point.x, point.y, pass);
    else
    {
        const size_t count = ring.elementCount();
        checkInterrupt(count);
        findIndexInCountedLoop(0, count, [&](size_t index)
        {
            pass(index);
            return on_boundary;
        });
    }

    if (on_boundary)
        return 0;
    return winding != 0 ? 1 : -1;
}

/// A point and a polygon: the distance to the exterior ring if the point is outside it, to the hole if it is in a hole,
/// otherwise zero.
void pointPolygon(const Point & point, Prepared & geometry, const Unit & polygon, bool point_is_first, Search & search)
{
    const Query query(point);
    Chain & shell = geometry.chains[polygon.chain_begin];
    if (pointInRing(point, shell) < 0)
    {
        scanChain(query, shell, point_is_first, search);
        return;
    }

    for (size_t i = polygon.chain_begin + 1; i < polygon.chain_end; ++i)
    {
        Chain & hole = geometry.chains[i];
        if (pointInRing(point, hole) >= 0)
        {
            scanChain(query, hole, point_is_first, search);
            return;
        }
    }

    if (0 < search.best)
    {
        search.best = 0;
        search.first = point;
        search.second = point;
    }
}

/// A line and a polygon.
void linePolygon(Chain & line, Prepared & geometry, const Unit & polygon, bool line_is_first, Search & search)
{
    const Point & start = line.data[0];
    Chain & shell = geometry.chains[polygon.chain_begin];
    if (pointInRing(start, shell) < 0)
    {
        scanChains(line, shell, line_is_first, search);
        return;
    }

    for (size_t i = polygon.chain_begin + 1; i < polygon.chain_end; ++i)
    {
        scanChains(line, geometry.chains[i], line_is_first, search);
        if (search.done())
            return;
    }

    for (size_t i = polygon.chain_begin + 1; i < polygon.chain_end; ++i)
        if (pointInRing(start, geometry.chains[i]) >= 0)
            return;

    /// The line starts inside the polygon and does not cross its holes.
    if (0 < search.best)
    {
        search.best = 0;
        search.first = start;
        search.second = start;
    }
}

/// Two polygons.
void polygonPolygon(Prepared & a, const Unit & polygon_a, Prepared & b, const Unit & polygon_b, Search & search)
{
    Chain & shell_a = a.chains[polygon_a.chain_begin];
    Chain & shell_b = b.chains[polygon_b.chain_begin];
    const Point & start_a = shell_a.data[0];
    const Point & start_b = shell_b.data[0];

    const bool a_is_outside = pointInRing(start_a, shell_b) < 0;
    const bool b_is_outside = pointInRing(start_b, shell_a) < 0;
    if (a_is_outside && b_is_outside)
    {
        scanChains(shell_a, shell_b, true, search);
        return;
    }

    for (size_t i = polygon_b.chain_begin + 1; i < polygon_b.chain_end; ++i)
    {
        if (pointInRing(start_a, b.chains[i]) >= 0)
        {
            scanChains(shell_a, b.chains[i], true, search);
            return;
        }
    }

    for (size_t i = polygon_a.chain_begin + 1; i < polygon_a.chain_end; ++i)
    {
        if (pointInRing(start_b, a.chains[i]) >= 0)
        {
            scanChains(a.chains[i], shell_b, true, search);
            return;
        }
    }

    if (0 < search.best)
    {
        const Point & inside = a_is_outside ? start_b : start_a;
        search.best = 0;
        search.first = inside;
        search.second = inside;
    }
}

inline bool isTooFar(const Box & a, const Box & b, const Search & search)
{
    return !(boxDistanceSquared(a, b) <= search.limitSquared(search.best));
}

/// A point of the first (or of the second) geometry against an element of the other one.
void pointUnit(const Point & point, Prepared & geometry, const Unit & unit, bool point_is_first, Search & search)
{
    /// A search of a tree, and there is one for every point of a geometry and every element of the other one.
    checkInterrupt();
    if (isTooFar(Box(point, point), unit.box, search))
        return;

    if (unit.kind == UnitKind::Polygon)
        pointPolygon(point, geometry, unit, point_is_first, search);
    else
        scanChain(Query(point), geometry.chains[unit.chain_begin], point_is_first, search);
}

/// The search of PostGIS: the elements of `a` in their order, for each of them the elements of `b` in their order.
void searchNearest(Prepared & a, Prepared & b, Search & search)
{
    for (const Unit & unit_a : a.units)
    {
        if (unit_a.kind == UnitKind::Points)
        {
            const Chain & points = a.chains[unit_a.chain_begin];
            for (size_t i = 0; i < points.size; ++i)
            {
                for (const Unit & unit_b : b.units)
                {
                    pointUnit(points.data[i], b, unit_b, true, search);
                    if (search.done())
                        return;
                }
            }
            continue;
        }

        for (const Unit & unit_b : b.units)
        {
            if (unit_b.kind == UnitKind::Points)
            {
                const Chain & points = b.chains[unit_b.chain_begin];
                for (size_t i = 0; i < points.size; ++i)
                {
                    pointUnit(points.data[i], a, unit_a, false, search);
                    if (search.done())
                        return;
                }
                continue;
            }

            checkInterrupt();
            if (isTooFar(unit_a.box, unit_b.box, search))
                continue;

            if (unit_a.kind == UnitKind::Line && unit_b.kind == UnitKind::Line)
                scanChains(a.chains[unit_a.chain_begin], b.chains[unit_b.chain_begin], true, search);
            else if (unit_a.kind == UnitKind::Line)
                linePolygon(a.chains[unit_a.chain_begin], b, unit_b, true, search);
            else if (unit_b.kind == UnitKind::Line)
                linePolygon(b.chains[unit_b.chain_begin], a, unit_a, false, search);
            else
                polygonPolygon(a, unit_a, b, unit_b, search);

            if (search.done())
                return;
        }
    }
}

inline Float64 slackOf(const Prepared & a, const Prepared & b)
{
    return 32 * std::numeric_limits<Float64>::epsilon() * std::max(a.max_abs, b.max_abs);
}

/// Returns false if there is no answer: a geometry is empty (or the distances overflow).
bool findNearest(Prepared & a, Prepared & b, bool need_points, Float64 threshold, Search & search)
{
    if (a.empty() || b.empty())
        return false;

    search.measure = need_points ? SegmentMeasure::CrossAndPoint : SegmentMeasure::Cross;
    search.threshold = threshold;
    search.slack = slackOf(a, b);
    searchNearest(a, b, search);
    return search.best != infinity;
}

/// The distance from a point to a geometry (zero inside a polygon), unless it is greater than `search.best`.
void pointGeometry(const Point & point, Prepared & geometry, Search & search)
{
    for (const Unit & unit : geometry.units)
    {
        pointUnit(point, geometry, unit, true, search);
        if (search.done())
            return;
    }
}


/// The vertices that can be the ends of the longest line: all points; of polygons, the points of the exterior rings.
template <typename F>
void forEachFarVertex(const GeometryView & geometry, F && f)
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

/** `ST_MaxDistance` and `ST_LongestLine` of PostGIS work on the convex hulls of the geometries as GEOS returns them:
  * one point; or the two ends of a line, if all points are on one line; or the vertices of a polygon, clockwise from
  * the lowest of them (the leftmost of the lowest ones). The order of the vertices decides which of several
  * farthest pairs is returned.
  */
enum class HullKind : UInt8
{
    Empty,
    Point,
    Line,
    Polygon,
};

struct Hull
{
    HullKind kind = HullKind::Empty;
    Vector<Point> vertices;
};

/// The hull of a geometry with the tree of its vertices, which is built when a large hull is searched.
struct HullSide
{
    Hull hull;
    PackedTree tree;
    bool has_tree = false;
};

inline bool isLower(const Point & left, const Point & right)
{
    return left.y < right.y || (left.y == right.y && left.x < right.x);
}

/// `ring` is the working memory.
void makeHull(const GeometryView & geometry, Ring & ring, Hull & hull)
{
    hull.kind = HullKind::Empty;
    hull.vertices.clear();

    convexHull(geometry, ring);
    /// There are no points, or a coordinate is NaN.
    if (ring.empty())
        return;

    /// The hull of points on one line is its two ends and the first of them two more times.
    const bool is_flat = ring.size() == 4 && ring[0] == ring[2];
    if (!is_flat)
    {
        /// The ring is clockwise, as the one of GEOS, but it starts from the leftmost point.
        const size_t count = ring.size() - 1;
        size_t first = 0;
        for (size_t i = 1; i < count; ++i)
        {
            checkInterruptAtStep(i);
            if (isLower(ring[i], ring[first]))
                first = i;
        }

        hull.kind = HullKind::Polygon;
        hull.vertices.reserve(count);
        for (size_t i = 0; i < count; ++i)
        {
            checkInterruptAtStep(i);
            hull.vertices.push_back(ring[(first + i) % count]);
        }
        return;
    }

    const Point left = ring[0];
    const Point right = ring[1];
    if (left == right)
    {
        hull.kind = HullKind::Point;
        hull.vertices.push_back(left);
        return;
    }

    /// Two different points keep the order that they have in the geometry;
    /// if there are more points on the line, the lower end is the first.
    bool has_more = false;
    bool is_first_found = false;
    bool left_is_first = false;
    forEachFarVertex(geometry, [&](const Point & point)
    {
        if (point == left || point == right)
        {
            if (!is_first_found)
                left_is_first = point == left;
            is_first_found = true;
        }
        else
            has_more = true;
    });
    if (has_more)
        left_is_first = isLower(left, right);

    hull.kind = HullKind::Line;
    hull.vertices.push_back(left_is_first ? left : right);
    hull.vertices.push_back(left_is_first ? right : left);
}

struct FarthestPair
{
    Float64 distance = -1;
    Point first;
    Point second;
};

/// The first pair of vertices of the hulls at the largest distance, in the order in which PostGIS compares them.
/// Returns false if a geometry is empty.
bool findFarthest(HullSide & side_a, HullSide & side_b, FarthestPair & res)
{
    const Hull & hull_a = side_a.hull;
    const Hull & hull_b = side_b.hull;
    if (hull_a.kind == HullKind::Empty || hull_b.kind == HullKind::Empty)
        return false;

    /// The vertices of the first geometry are taken one by one, each against all vertices of the second one;
    /// but a line against a polygon is always the line first.
    const bool b_is_outer = hull_a.kind == HullKind::Polygon && hull_b.kind == HullKind::Line;
    const Vector<Point> & outer = b_is_outer ? hull_b.vertices : hull_a.vertices;
    const Vector<Point> & inner = b_is_outer ? hull_a.vertices : hull_b.vertices;

    constexpr size_t max_pairs_to_compare_all = 4096;
    if (outer.size() <= max_pairs_to_compare_all / inner.size())
    {
        for (const Point & from : outer)
        {
            for (const Point & to : inner)
            {
                const Float64 distance = pointDistance(from, to);
                if (distance > res.distance)
                {
                    res.distance = distance;
                    res.first = b_is_outer ? to : from;
                    res.second = b_is_outer ? from : to;
                }
            }
        }
        return res.distance >= 0;
    }

    /// Large hulls (of circles, for example): the vertices that can be farther than what is found are taken from a tree,
    /// with the same result as the loops above: of the vertices at the same distance the first one stays.
    HullSide & inner_side = b_is_outer ? side_a : side_b;
    if (!inner_side.has_tree)
    {
        inner_side.tree.build(inner.size(), [&](size_t index) { return Box(inner[index], inner[index]); });
        inner_side.has_tree = true;
    }
    const PackedTree & tree = inner_side.tree;

    Float64 max_abs = 0;
    for (const Vector<Point> * vertices : {&outer, &inner})
    {
        forEachWithInterrupt(*vertices, [&](const Point & point)
        {
            max_abs = std::max({max_abs, std::fabs(point.x), std::fabs(point.y)});
        });
    }
    /// A calculated distance can be greater than the distance to the farthest corner of a box by the rounding errors.
    const Float64 slack = 32 * std::numeric_limits<Float64>::epsilon() * max_abs;
    auto limit_squared = [&](Float64 distance)
    {
        const Float64 limit = distance - slack;
        return limit > 0 ? limit * limit : 0.0;
    };

    for (const Point & from : outer)
    {
        checkInterrupt();
        Float64 best = res.distance;
        size_t best_index = npos;
        tree.visitFar(from, limit_squared(best), [&](size_t index)
        {
            const Float64 distance = pointDistance(from, inner[index]);
            if (distance > best || (distance == best && best_index != npos && index < best_index))
            {
                best = distance;
                best_index = index;
            }
            return limit_squared(best);
        });

        if (best_index != npos)
        {
            res.distance = best;
            res.first = b_is_outer ? inner[best_index] : from;
            res.second = b_is_outer ? from : inner[best_index];
        }
    }
    return res.distance >= 0;
}

/// `ring` is the working memory.
void makeHullSide(const GeometryView & geometry, Ring & ring, HullSide & side)
{
    makeHull(geometry, ring, side.hull);
    side.has_tree = false;
}

inline void writeLine(const Point & first, const Point & second, Geometry & result)
{
    result.clear(GeometryType::LineString);
    result.add(first);
    result.add(second);
}

void checkDistanceArgument(Float64 distance)
{
    if (distance < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The distance (tolerance) cannot be less than zero, got {}", distance);
}


/** `ST_DFullyWithin`: is a segment of `b` covered by the buffer of `a`?
  * The buffer is the union of the discs around the points of `a`, of the "stadiums" around its segments and of its polygons.
  * Each of them is convex (a polygon is cut into the pieces between the crossings with the segment), so it covers
  * one interval of the segment, and the segment is covered if the intervals cover [0, 1] together.
  */
struct Interval
{
    Float64 begin = 0;
    Float64 end = 0;
};

/// The terms of the equation `|q + t * w|^2 = distance^2` for `t`.
struct DiscTerms
{
    /// `|w|^2` and `q * w`.
    Float64 a = 0;
    Float64 b = 0;
    /// `q x w`: the distance of the centre from the line of the segment times the length of the segment.
    Float64 cross = 0;
    /// The two parts of the discriminant, `a * distance^2` and `(q x w)^2`.
    Float64 reach = 0;
    Float64 cross_squared = 0;
};

inline DiscTerms discTerms(Float64 qx, Float64 qy, Float64 wx, Float64 wy, Float64 distance)
{
    DiscTerms terms;
    terms.a = wx * wx + wy * wy;
    terms.b = qx * wx + qy * wy;
    terms.cross = qx * wy - qy * wx;
    terms.reach = terms.a * distance * distance;
    terms.cross_squared = terms.cross * terms.cross;
    return terms;
}

/// The same terms for numbers whose products of four are not in the range of `Float64`, while the numbers and
/// their squares are (a segment of the length 1e100 and the distance 1e60, or 1e-100 and 1e-110). The values
/// of `t` do not depend on the unit of length, so all the numbers are multiplied by the power of two that makes
/// the largest of them about one, which changes no digit of them.
NO_INLINE DiscTerms discTermsOfExtremeNumbers(Float64 qx, Float64 qy, Float64 wx, Float64 wy, Float64 distance)
{
    const Float64 magnitude = std::max({std::abs(qx), std::abs(qy), std::abs(wx), std::abs(wy), distance});
    if (!(magnitude > 0) || !std::isfinite(magnitude))
        return discTerms(qx, qy, wx, wy, distance);

    const int shift = -std::ilogb(magnitude);
    return discTerms(
        std::scalbn(qx, shift), std::scalbn(qy, shift), std::scalbn(wx, shift), std::scalbn(wy, shift), std::scalbn(distance, shift));
}

/// The part of the segment `p + t * w`, `t` in [0, 1], that is not farther than `distance` from the point `center`.
inline bool discInterval(const Point & p, Float64 wx, Float64 wy, const Point & center, Float64 distance, Interval & res)
{
    const Float64 qx = p.x - center.x;
    const Float64 qy = p.y - center.y;

    /// The discriminant of `|q + t * w|^2 = distance^2` is `b^2 - a * (|q|^2 - distance^2)`: the difference of two
    /// numbers of the size of `|q|^2 * |w|^2`, in which nothing is left of the distance when the segment is
    /// a hundred million times longer than it. The same number is `a * distance^2 - (q x w)^2`, where the cross
    /// product is the distance of the centre from the line of the segment times the length of the segment.
    DiscTerms terms = discTerms(qx, qy, wx, wy, distance);

    /// Both parts are products of four numbers. If the larger of them is far inside of the range, it has all its
    /// digits, and the smaller one has them or does not matter next to it. Otherwise one of them is infinite or has
    /// lost its digits (an infinite one made an infinite root, and one disc covered the whole segment), unless both
    /// are exact zeros: the centre is on the line of the segment and the distance is zero.
    constexpr Float64 min_product = 0x1p-768;
    constexpr Float64 max_product = 0x1p768;
    const Float64 larger = std::max(terms.reach, terms.cross_squared);
    if (!(larger >= min_product && larger <= max_product) && !(distance == 0 && terms.cross == 0)) [[unlikely]]
        terms = discTermsOfExtremeNumbers(qx, qy, wx, wy, distance);

    const Float64 discriminant = terms.reach - terms.cross_squared;
    if (!(discriminant >= 0) || terms.a == 0)
        return false;
    const Float64 root = std::sqrt(discriminant);
    res.begin = (-terms.b - root) / terms.a;
    res.end = (-terms.b + root) / terms.a;
    return true;
}

/// The values of `t` for which `low <= c0 + t * c1 <= high`. Returns false if there are none.
inline bool linearInterval(Float64 c0, Float64 c1, Float64 low, Float64 high, Interval & res)
{
    if (c1 == 0)
    {
        if (!(c0 >= low && c0 <= high))
            return false;
        res.begin = -infinity;
        res.end = infinity;
        return true;
    }
    const Float64 t1 = (low - c0) / c1;
    const Float64 t2 = (high - c0) / c1;
    res.begin = std::min(t1, t2);
    res.end = std::max(t1, t2);
    return true;
}

class SegmentCoverage
{
public:
    SegmentCoverage(Prepared & geometry_, Float64 distance_) : geometry(geometry_), distance(distance_)
    {
        for (const Unit & unit : geometry.units)
            has_polygons |= unit.kind == UnitKind::Polygon;
        checkInterruptAfterPass(geometry.units.size());
    }

    /// The point is not farther than `distance` from the geometry.
    bool coversPoint(const Point & point)
    {
        Search search;
        search.threshold = distance;
        search.measure = SegmentMeasure::Cross;
        search.slack = slack();
        pointGeometry(point, geometry, search);
        return search.best <= distance;
    }

    bool coversSegment(const Point & p, const Point & q)
    {
        if (p == q)
            return coversPoint(p);

        /// Most segments are decided by the point of the geometry that is the nearest to the first end: if that end
        /// is too far, the segment is not covered; if both ends are near enough to that one point, the segment is
        /// covered, because a disc is convex. Otherwise everything that is near the segment has to be looked at:
        /// that is only for the segments at the edge of the buffer, so the time does not grow as the product of the sizes.
        Search search;
        search.slack = slack();
        pointGeometry(p, geometry, search);
        if (!(search.best <= distance))
            return false;
        if (pointDistance(p, search.second) <= distance && pointDistance(q, search.second) <= distance)
            return true;

        /// The ends of the segment are the points that are known exactly: the answer for them is not left to the intervals.
        if (!coversPoint(q))
            return false;

        const Float64 wx = q.x - p.x;
        const Float64 wy = q.y - p.y;
        const Box box = segmentBox(p, q);
        const Float64 limit_squared = (distance + slack()) * (distance + slack());

        intervals.clear();
        for (Chain & chain : geometry.usedChains())
        {
            checkInterrupt();
            if (!(boxDistanceSquared(box, chain.box) <= limit_squared))
                continue;

            auto add = [&](size_t index)
            {
                if (chain.is_points)
                    addDisc(p, wx, wy, chain.data[index]);
                else
                    addStadium(p, wx, wy, chain.data[index], chain.data[index + 1]);
            };

            if (chain.useTree())
            {
                chain.tree.visitNear(box, limit_squared, [&](size_t index)
                {
                    add(index);
                    return limit_squared;
                });
            }
            else
            {
                const size_t count = chain.elementCount();
                for (size_t index = 0; index < count; ++index)
                {
                    checkInterruptAtStep(index);
                    add(index);
                }
            }
        }

        if (!has_polygons)
            return isCovered(p, wx, wy, true);
        if (isCovered(p, wx, wy, false))
            return true;

        /// The pieces of the segment inside the polygons: between two crossings with the rings a piece is inside or outside
        /// as a whole, and its middle tells which.
        cuts.clear();
        cuts.push_back(0);
        cuts.push_back(1);
        for (const Unit & unit : geometry.units)
        {
            checkInterrupt();
            if (unit.kind != UnitKind::Polygon)
                continue;
            for (size_t i = unit.chain_begin; i < unit.chain_end; ++i)
            {
                checkInterrupt();
                Chain & ring = geometry.chains[i];
                if (ring.is_points || boxDistanceSquared(box, ring.box) > 0)
                    continue;

                auto add = [&](size_t index) { addCuts(p, wx, wy, ring.data[index], ring.data[index + 1]); };
                if (ring.useTree())
                {
                    ring.tree.visitNear(box, 0, [&](size_t index)
                    {
                        add(index);
                        return 0.0;
                    });
                }
                else
                {
                    const size_t count = ring.elementCount();
                    for (size_t index = 0; index < count; ++index)
                    {
                        checkInterruptAtStep(index);
                        add(index);
                    }
                }
            }
        }

        /// Equal cuts are the same number, so the result does not depend on how the sort is done.
        interruptibleSort(cuts.begin(), cuts.end(), [](Float64 left, Float64 right) { return left < right; });
        for (size_t i = 1; i < cuts.size(); ++i)
        {
            if (cuts[i] == cuts[i - 1])
                continue;
            const Float64 middle = (cuts[i - 1] + cuts[i]) / 2;
            if (isInsidePolygons(Point(p.x + middle * wx, p.y + middle * wy)))
                intervals.push_back(Interval{cuts[i - 1], cuts[i]});
        }
        return isCovered(p, wx, wy, true);
    }

    /// All points of `other` are not farther than `distance` from one point of the geometry (from the one that is
    /// the nearest to the first point of `other`): then everything between them is not farther either, because
    /// a disc is convex. It is so for most polygons that are small in comparison with the distance.
    bool coversByOnePoint(const GeometryView & other)
    {
        const Point * start = nullptr;
        for (const Part & part : other.parts)
        {
            if (part.size != 0)
            {
                start = part.data;
                break;
            }
        }
        if (!start)
            return false;

        Search search;
        search.slack = slack();
        pointGeometry(*start, geometry, search);
        if (!(search.best <= distance))
            return false;

        const Point center = search.second;
        for (const Part & part : other.parts)
        {
            checkInterrupt();
            for (size_t i = 0; i < part.size; ++i)
            {
                checkInterruptAtStep(i);
                if (!(pointDistance(part.data[i], center) <= distance))
                    return false;
            }
        }
        return true;
    }

private:
    Prepared & geometry;
    Float64 distance;
    bool has_polygons = false;
    Vector<Interval> intervals;
    Vector<Float64> cuts;

    [[nodiscard]] Float64 slack() const { return 32 * std::numeric_limits<Float64>::epsilon() * geometry.max_abs; }

    void addInterval(Interval interval)
    {
        interval.begin = std::max(interval.begin, 0.0);
        interval.end = std::min(interval.end, 1.0);
        if (interval.begin <= interval.end)
            intervals.push_back(interval);
    }

    void addDisc(const Point & p, Float64 wx, Float64 wy, const Point & center)
    {
        Interval interval;
        if (discInterval(p, wx, wy, center, distance, interval))
            addInterval(interval);
    }

    /// The points not farther than `distance` from the segment `(u, v)` are the two discs around its ends and
    /// the rectangle between them; the three intervals make one, because the set is convex.
    void addStadium(const Point & p, Float64 wx, Float64 wy, const Point & u, const Point & v)
    {
        const Float64 ex = v.x - u.x;
        const Float64 ey = v.y - u.y;
        const Float64 length_squared = ex * ex + ey * ey;
        if (length_squared == 0)
        {
            addDisc(p, wx, wy, u);
            return;
        }

        Interval res{infinity, -infinity};
        Interval interval;
        if (discInterval(p, wx, wy, u, distance, interval))
            res = interval;
        if (discInterval(p, wx, wy, v, distance, interval))
        {
            res.begin = std::min(res.begin, interval.begin);
            res.end = std::max(res.end, interval.end);
        }

        /// In the rectangle the projection on the segment is between its ends, and the distance from its line is small.
        const Float64 qx = p.x - u.x;
        const Float64 qy = p.y - u.y;
        const Float64 length = std::sqrt(length_squared);
        Interval along;
        Interval across;
        if (linearInterval((qx * ex + qy * ey) / length_squared, (wx * ex + wy * ey) / length_squared, 0, 1, along)
            && linearInterval((ex * qy - ey * qx) / length, (ex * wy - ey * wx) / length, -distance, distance, across))
        {
            const Float64 begin = std::max(along.begin, across.begin);
            const Float64 end = std::min(along.end, across.end);
            if (begin <= end)
            {
                res.begin = std::min(res.begin, begin);
                res.end = std::max(res.end, end);
            }
        }

        addInterval(res);
    }

    /// Where the segment `p + t * w` meets the segment `(u, v)` of a ring.
    void addCuts(const Point & p, Float64 wx, Float64 wy, const Point & u, const Point & v)
    {
        const Float64 ex = v.x - u.x;
        const Float64 ey = v.y - u.y;
        const Float64 denominator = wx * ey - wy * ex;
        const Float64 length_squared = wx * wx + wy * wy;
        if (denominator != 0)
        {
            const Float64 t = ((u.x - p.x) * ey - (u.y - p.y) * ex) / denominator;
            if (t > 0 && t < 1)
                cuts.push_back(t);
        }

        /// The ends of the segment of the ring that are on the segment or next to it (also if the segments are parallel).
        for (const Point * end : {&u, &v})
        {
            const Float64 t = ((end->x - p.x) * wx + (end->y - p.y) * wy) / length_squared;
            if (t > 0 && t < 1)
                cuts.push_back(t);
        }
    }

    bool isInsidePolygons(const Point & point)
    {
        for (const Unit & unit : geometry.units)
        {
            if (unit.kind != UnitKind::Polygon || pointInRing(point, geometry.chains[unit.chain_begin]) < 0)
                continue;
            bool in_hole = false;
            for (size_t i = unit.chain_begin + 1; i < unit.chain_end && !in_hole; ++i)
                in_hole = pointInRing(point, geometry.chains[i]) > 0;
            if (!in_hole)
                return true;
        }
        return false;
    }

    /// The intervals cover the segment `p + t * w`, `t` in [0, 1], together.
    ///
    /// The ends of the intervals are calculated with an error, so two intervals that meet at one point can come out
    /// with a gap between them. How wide such a gap can be depends on the segment and on the distance, and what is
    /// narrow as a part of the segment can be many times wider than the distance if the segment is long. So a gap is
    /// not compared with a tolerance: the point in its middle is looked at. If the gap is real, nothing covers that
    /// point; if the point is covered, what covers it has an interval there, and the gap is the error of its end.
    /// It is so only if `is_complete`: everything that can cover a point of the segment has its interval in the list.
    /// Otherwise a gap is a gap.
    bool isCovered(const Point & p, Float64 wx, Float64 wy, bool is_complete)
    {
        /// By the end too: the order of the intervals with the same beginning is not left to the sort
        /// (the answer does not depend on it, the order in which they are looked at does).
        /// One segment can have an interval for every element of a geometry of millions of points.
        interruptibleSort(intervals.begin(), intervals.end(), [](const Interval & left, const Interval & right)
        {
            return left.begin < right.begin || (left.begin == right.begin && left.end < right.end);
        });

        auto is_gap_covered = [&](Float64 begin, Float64 end)
        {
            if (!is_complete)
                return false;
            const Float64 middle = begin / 2 + end / 2;
            return coversPoint(Point(p.x + middle * wx, p.y + middle * wy));
        };

        Float64 covered = 0;
        for (const Interval & interval : intervals)
        {
            if (interval.begin > covered && !is_gap_covered(covered, interval.begin))
                return false;
            covered = std::max(covered, interval.end);
            if (covered >= 1)
                return true;
        }
        return is_gap_covered(covered, 1);
    }
};

/// The lines or the rings are not farther than the distance from the geometry of `coverage`.
bool coversLines(SegmentCoverage & coverage, std::span<const Part> parts)
{
    for (const Part & part : parts)
    {
        checkInterrupt();
        if (part.size == 1 && !coverage.coversPoint(part.data[0]))
            return false;
        for (size_t i = 1; i < part.size; ++i)
            if (!coverage.coversSegment(part.data[i - 1], part.data[i]))
                return false;
    }
    return true;
}

/// Calls `f(rings)` for every polygon of an areal geometry that has an exterior ring.
/// Stops and returns false when `f` returns false.
template <typename F>
bool forEachPolygon(const GeometryView & geometry, F && f)
{
    const size_t part_count = geometry.parts.size();
    size_t begin = 0;
    while (begin < part_count)
    {
        checkInterrupt();
        size_t end = begin + 1;
        while (end < part_count && !geometry.parts[end].starts_polygon)
            ++end;
        checkInterruptAfterPass(end - begin);
        if (geometry.parts[begin].size != 0 && !f(geometry.parts.subspan(begin, end - begin)))
            return false;
        begin = end;
    }
    return true;
}

inline GeometryView polygonView(std::span<const Part> rings)
{
    return GeometryView{Dimension::Areal, rings, GeometryType::Polygon};
}

/// The point is inside a polygon of the geometry: not on a ring and not in a hole. By the exact side
/// (`PointInRing` of `PointInGeometry.h` has the tolerance of Boost.Geometry, which is absolute for small coordinates).
bool isStrictlyInside(const Point & point, Prepared & geometry)
{
    for (const Unit & unit : geometry.units)
    {
        if (unit.kind != UnitKind::Polygon || pointInRing(point, geometry.chains[unit.chain_begin]) <= 0)
            continue;
        bool is_excluded = false;
        for (size_t i = unit.chain_begin + 1; i < unit.chain_end && !is_excluded; ++i)
            is_excluded = pointInRing(point, geometry.chains[i]) >= 0;
        if (!is_excluded)
            return true;
    }
    return false;
}

/// The buffer of one or two convex things (points, segments, triangles) goes around nothing:
/// their buffers are convex, and what two convex sets have in common is in one piece.
bool isOfTwoConvexPieces(Prepared & geometry)
{
    size_t count = 0;
    for (const Unit & unit : geometry.units)
    {
        const Chain & chain = geometry.chains[unit.chain_begin];
        if (unit.kind == UnitKind::Points)
            count += chain.size;
        else if (unit.kind == UnitKind::Line)
            count += chain.size - 1;
        else if (unit.chain_end - unit.chain_begin == 1 && (chain.size <= 3 || (chain.size == 4 && chain.data[0] == chain.data[3])))
            count += 1;
        else
            return false;

        if (count > 2)
            return false;
    }
    return true;
}

/** `ST_DFullyWithin` for the inside of the polygons of the second geometry, `b`.
  *
  * When the boundary of a polygon of `b` is within the distance of `a`, the inside of the polygon is within it too,
  * unless the buffer of `a` goes around a place that it does not cover, and the place is inside the polygon: a hole
  * of a polygon of `a` that the buffer does not fill, the middle of a closed line, the place between several points.
  * The boundary of the polygon does not pass through such a place, so the place is inside the polygon as a whole
  * or outside of it as a whole, and one point of the place tells which.
  *
  * The places are found in the buffer of `a` as a polygon, which is made as PostGIS makes it for this function
  * (16 segments in a quarter of a circle): they are the holes of the buffer if it is one polygon; otherwise
  * the parts of a frame around the buffer that the buffer does not cover, except the part that reaches the frame.
  * The point of a place (its witness) is a point of its part that is farther from `a` than the distance.
  * That is tested with the distance itself, so the answer "not within" is never an effect of the approximation.
  *
  * The polygon is not the buffer: its arcs are chords, and the shallow concavities of the lines are deleted before
  * the offset. It contains the buffer of 0.99 of the distance and is inside the buffer of 1.01 of it. So:
  * - if the boundary of a polygon of `b` is within 0.99 of the distance, it does not meet the parts, and
  *   the witnesses decide;
  * - otherwise the part of that polygon of `b` that the polygon of the buffer does not cover is calculated and
  *   searched for a witness the same way: it is narrow pieces along the boundary, or it has a place in it.
  * A place is missed only if its part is so narrow that neither the point on its surface nor the center of its
  * largest inscribed circle is farther than the distance: places that are narrower than about 1 % of the distance.
  *
  * The buffer is made for a distance that is not less than 1e-12 of the largest coordinate of `a` (the offsets
  * of a smaller distance are lost in the rounding of the coordinates), also for the distance 0. Then the witnesses
  * decide, and a place that is narrower than that is missed.
  *
  * The object keeps the buffer and the witnesses of the last geometry and distance, and the memory of the operations.
  */
class InsideCoverage
{
public:
    /// The first geometry is another one in the calls that follow.
    void forget() { is_made = false; }

    /// The inside of the polygons of `b`, whose boundaries are within the distance, is within the distance too.
    /// `coverage` is of `prepared` (which is of `a`) and of `distance`.
    bool covers(Prepared & prepared, SegmentCoverage & coverage, const GeometryView & a, const GeometryView & b, Float64 distance)
    {
        if (!is_made || made_distance != distance)
            make(prepared, coverage, a, distance);

        bool b_is_prepared = false;
        auto is_inside_b = [&](const Point & point)
        {
            if (!b_is_prepared)
            {
                prepared_b.assign(b);
                b_is_prepared = true;
            }
            return isStrictlyInside(point, prepared_b);
        };

        for (const Point & witness : witnesses)
            if (is_inside_b(witness))
                return false;

        const Float64 inner_distance = (1 - polygon_error) * buffer_distance;
        if (distance <= inner_distance)
            return true;

        SegmentCoverage inner(prepared, inner_distance);
        return forEachPolygon(b, [&](std::span<const Part> rings)
        {
            if (coversLines(inner, rings))
                return true;

            overlay_engine.overlay(polygonView(rings), buffer_view, OverlayOperation::Difference, 0, uncovered);
            return forEachPolygon(uncovered.view(uncovered_parts), [&](std::span<const Part> uncovered_rings)
            {
                /// The point is of `b` unless the rounding of the overlay has moved it out.
                Point witness;
                return !(findWitness(coverage, polygonView(uncovered_rings), witness) && is_inside_b(witness));
            });
        });
    }

private:
    static constexpr Int64 quad_segs = 16;
    static constexpr Float64 polygon_error = 0.01;
    static constexpr Float64 min_relative_distance = 1e-12;

    bool is_made = false;
    /// The distance of the question and the distance of the buffer.
    Float64 made_distance = 0;
    Float64 buffer_distance = 0;
    Geometry buffer;
    Vector<Part> buffer_parts;
    GeometryView buffer_view;
    Vector<Point> witnesses;

    BufferEngine buffer_engine;
    OverlayEngine overlay_engine;
    Geometry uncovered;
    Vector<Part> uncovered_parts;
    Prepared prepared_b;

    /// A point of the polygon that is farther from the geometry of `coverage` than its distance.
    static bool findWitness(SegmentCoverage & coverage, const GeometryView & polygon, Point & witness)
    {
        return (pointOnSurfaceOf(polygon, witness) && !coverage.coversPoint(witness))
            || (maximumInscribedCircleCenter(polygon, witness) && !coverage.coversPoint(witness));
    }

    void make(Prepared & prepared, SegmentCoverage & coverage, const GeometryView & a, Float64 distance)
    {
        is_made = false;
        witnesses.clear();
        made_distance = distance;
        buffer_distance = std::max(distance, min_relative_distance * prepared.max_abs);

        BufferParameters parameters;
        parameters.quad_segs = quad_segs;
        buffer_engine.buffer(a, buffer_distance, parameters, buffer);
        buffer_view = buffer.view(buffer_parts);

        size_t polygon_count = 0;
        forEachPolygon(buffer_view, [&](std::span<const Part>)
        {
            ++polygon_count;
            return true;
        });

        if (polygon_count == 1)
        {
            /// The places of one polygon are its holes.
            for (const Part & part : buffer_view.parts)
            {
                checkInterrupt();
                if (part.starts_polygon || part.size == 0 || &part == buffer_view.parts.data())
                    continue;

                Part hole = part;
                hole.starts_polygon = true;
                Point witness;
                if (findWitness(coverage, polygonView(std::span<const Part>(&hole, 1)), witness))
                    witnesses.push_back(witness);
            }
        }
        else if (polygon_count > 1)
        {
            /// Polygons can be in the holes of other polygons, and several polygons that touch each other
            /// can go around a place together.
            const Box box = boxOfPoints(buffer.points.data(), buffer.points.size());
            const Float64 margin = std::max(box.max_corner.x - box.min_corner.x, box.max_corner.y - box.min_corner.y);
            const Float64 left = box.min_corner.x - margin;
            const Float64 bottom = box.min_corner.y - margin;
            const Float64 right = box.max_corner.x + margin;
            const Float64 top = box.max_corner.y + margin;
            const std::array<Point, 5> frame{Point(left, bottom), Point(left, top), Point(right, top), Point(right, bottom), Point(left, bottom)};
            const Part frame_ring{frame.data(), frame.size(), true};

            overlay_engine.overlay(polygonView(std::span<const Part>(&frame_ring, 1)), buffer_view, OverlayOperation::Difference, 0, uncovered);
            forEachPolygon(uncovered.view(uncovered_parts), [&](std::span<const Part> rings)
            {
                /// The part that reaches the frame is what is around the buffer, not what the buffer is around.
                const Box ring_box = boxOfPoints(rings[0].data, rings[0].size);
                const bool is_enclosed = ring_box.min_corner.x > left + margin / 2 && ring_box.min_corner.y > bottom + margin / 2
                    && ring_box.max_corner.x < right - margin / 2 && ring_box.max_corner.y < top - margin / 2;

                Point witness;
                if (is_enclosed && findWitness(coverage, polygonView(rings), witness))
                    witnesses.push_back(witness);
                return true;
            });
        }
        is_made = true;
    }
};


/// The distance from a point to the points, the lines and the boundaries of the polygons of a geometry
/// (the measure of the Hausdorff distance: the inside of a polygon does not count).
Float64 distanceToBoundary(const Point & point, Prepared & geometry, Float64 slack)
{
    Search search;
    search.slack = slack;
    search.measure = SegmentMeasure::Projection;
    const Query query(point);
    for (Chain & chain : geometry.usedChains())
        scanChain(query, chain, true, search);
    return search.best;
}

size_t subSegmentCount(Float64 densify_fraction)
{
    /// The rounding of GEOS: a half goes up.
    const Float64 count = std::round(1.0 / densify_fraction);
    constexpr Float64 max_count = 1e9;
    if (!(count <= max_count))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The fraction {} divides a segment into too many parts", densify_fraction);
    return std::max<size_t>(1, static_cast<size_t>(count));
}

/// The largest of the distances from the vertices of `from` (and from the points that divide its segments
/// into `sub_segments` parts) to `to`.
Float64 directedHausdorff(const GeometryView & from, Prepared & to, size_t sub_segments, Float64 slack)
{
    Float64 res = 0;
    for (const Part & part : from.parts)
    {
        for (size_t i = 0; i < part.size; ++i)
        {
            checkInterrupt();
            res = std::max(res, distanceToBoundary(part.data[i], to, slack));
        }
    }

    if (sub_segments > 1 && from.dimension != Dimension::Pointlike)
    {
        const Float64 parts = static_cast<Float64>(sub_segments);
        for (const Part & part : from.parts)
        {
            for (size_t i = 1; i < part.size; ++i)
            {
                const Point & p0 = part.data[i - 1];
                const Point & p1 = part.data[i];
                const Float64 step_x = (p1.x - p0.x) / parts;
                const Float64 step_y = (p1.y - p0.y) / parts;
                checkInterrupt(sub_segments);
                for (size_t k = 1; k < sub_segments; ++k)
                {
                    const Float64 factor = static_cast<Float64>(k);
                    res = std::max(res, distanceToBoundary(Point(p0.x + factor * step_x, p0.y + factor * step_y), to, slack));
                }
            }
        }
    }
    return res;
}

std::optional<Float64> hausdorffDistanceImpl(const GeometryView & a, const GeometryView & b, size_t sub_segments)
{
    Prepared prepared_a(a);
    Prepared prepared_b(b);
    if (prepared_a.empty() || prepared_b.empty())
        return std::nullopt;

    if (sub_segments > 1)
    {
        constexpr size_t max_points = 10'000'000;
        const size_t segments = pointCount(a) + pointCount(b);
        if (segments > max_points / sub_segments)
            throw Exception(
                ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                "Too many points to measure for the Hausdorff distance: {} segments, each divided into {} parts (the limit is {})",
                segments, sub_segments, max_points);
    }

    const Float64 slack = slackOf(prepared_a, prepared_b);
    return std::max(directedHausdorff(a, prepared_b, sub_segments, slack), directedHausdorff(b, prepared_a, sub_segments, slack));
}


/// The vertices of a geometry one after another, with the segments of its lines and rings divided into equal parts.
class VertexSequence
{
public:
    VertexSequence(const GeometryView & geometry_, size_t sub_segments_)
        : geometry(geometry_), sub_segments(geometry_.dimension == Dimension::Pointlike ? 1 : sub_segments_)
    {
    }

    [[nodiscard]] size_t size() const
    {
        size_t res = 0;
        for (const Part & part : geometry.parts)
            if (part.size != 0)
                res += (part.size - 1) * sub_segments + 1;
        checkInterruptAfterPass(geometry.parts.size());
        return res;
    }

    void rewind()
    {
        part_index = 0;
        point_index = 0;
        sub_index = 0;
    }

    bool next(Point & point)
    {
        while (part_index < geometry.parts.size() && point_index >= geometry.parts[part_index].size)
        {
            ++part_index;
            point_index = 0;
            sub_index = 0;
        }
        if (part_index >= geometry.parts.size())
            return false;

        const Part & part = geometry.parts[part_index];
        const Point & p0 = part.data[point_index];
        if (sub_index == 0)
            point = p0;
        else
        {
            const Point & p1 = part.data[point_index + 1];
            const Float64 fraction = static_cast<Float64>(sub_index) / static_cast<Float64>(sub_segments);
            point = Point(p0.x + fraction * (p1.x - p0.x), p0.y + fraction * (p1.y - p0.y));
        }

        ++sub_index;
        if (sub_index == sub_segments || point_index + 1 == part.size)
        {
            sub_index = 0;
            ++point_index;
        }
        return true;
    }

private:
    const GeometryView & geometry;
    size_t sub_segments;
    size_t part_index = 0;
    size_t point_index = 0;
    size_t sub_index = 0;
};

/** The discrete Frechet distance as GEOS calculates it: by `DiscreteFrechetDistance` of JTS (the method of Devogele,
  * Esnault and Etienne). In the matrix of the pairs of vertices only the cells near the diagonal are examined:
  * the cells of the diagonal itself, and from each of them the cells down its column and along its row while the distance
  * of the pair is less than the largest distance on the diagonal (or the run of the previous cell of the diagonal
  * went as far). The result is the smallest, over the ways from the first pair to the last one through these cells
  * only, of the largest distance on the way. A way of the true discrete Frechet distance can leave these cells,
  * so the result can be greater than it: it is what PostGIS returns.
  *
  * The cells of a row are the cells of its run and the cells of the runs of the columns that reach it,
  * so the matrix is not stored: two rows of it are enough.
  */
class FrechetSearch
{
public:
    FrechetSearch(const Vector<Point> & points_a_, const Vector<Point> & points_b_)
        : points_a(points_a_), points_b(points_b_), size_a(points_a_.size()), size_b(points_b_.size())
    {
    }

    Float64 run()
    {
        makeDiagonal();
        findRuns();
        return findDistance();
    }

private:
    const Vector<Point> & points_a;
    const Vector<Point> & points_b;
    const size_t size_a;
    const size_t size_b;

    /// The cells of the diagonal: the line of Bresenham from the first pair to the last one.
    Vector<UInt32> diagonal_a;
    Vector<UInt32> diagonal_b;

    /// The cells `[first cell of the diagonal in the row, row_end)` of a row and
    /// `[first cell of the diagonal in the column, column_end)` of a column are the ones that are examined.
    Vector<UInt32> row_end;
    Vector<UInt32> column_end;

    [[nodiscard]] Float64 distanceOf(size_t index_a, size_t index_b) const
    {
        return pointDistance(points_a[index_a], points_b[index_b]);
    }

    void makeDiagonal()
    {
        const size_t count = std::max(size_a, size_b);
        diagonal_a.resize(count);
        diagonal_b.resize(count);

        const Int64 delta_a = static_cast<Int64>(size_a) - 1;
        const Int64 delta_b = static_cast<Int64>(size_b) - 1;
        if (size_a > size_b)
        {
            UInt32 index_b = 0;
            Int64 error = 2 * delta_b - delta_a;
            for (size_t index_a = 0; index_a < size_a; ++index_a)
            {
                checkInterruptAtStep(index_a);
                diagonal_a[index_a] = static_cast<UInt32>(index_a);
                diagonal_b[index_a] = index_b;
                if (error > 0)
                {
                    ++index_b;
                    error -= 2 * delta_a;
                }
                error += 2 * delta_b;
            }
        }
        else
        {
            UInt32 index_a = 0;
            Int64 error = 2 * delta_a - delta_b;
            for (size_t index_b = 0; index_b < size_b; ++index_b)
            {
                checkInterruptAtStep(index_b);
                diagonal_a[index_b] = index_a;
                diagonal_b[index_b] = static_cast<UInt32>(index_b);
                if (error > 0)
                {
                    ++index_a;
                    error -= 2 * delta_b;
                }
                error += 2 * delta_a;
            }
        }
    }

    void findRuns()
    {
        const size_t count = diagonal_a.size();

        Float64 max_on_diagonal = 0;
        assignWithInterrupt(row_end, size_a, 0);
        assignWithInterrupt(column_end, size_b, 0);
        for (size_t k = 0; k < count; ++k)
        {
            checkInterruptAtStep(k);
            const Float64 distance = distanceOf(diagonal_a[k], diagonal_b[k]);
            max_on_diagonal = std::max(max_on_diagonal, distance);
            row_end[diagonal_a[k]] = diagonal_b[k] + 1;
            column_end[diagonal_b[k]] = diagonal_a[k] + 1;
        }

        /// The time is proportional to the number of the cells.
        constexpr size_t max_cells = 1'000'000'000;
        size_t cells = count;

        /// Where the runs of the previous cell of the diagonal ended.
        size_t previous_end_a = 0;
        size_t previous_end_b = 0;
        for (size_t k = 0; k + 1 < count; ++k)
        {
            const size_t start_a = diagonal_a[k];
            const size_t start_b = diagonal_b[k];
            const bool next_is_below = diagonal_a[k + 1] == start_a + 1 && diagonal_b[k + 1] == start_b;
            const bool next_is_right = diagonal_a[k + 1] == start_a && diagonal_b[k + 1] == start_b + 1;

            /// Down the column. The next cell of the diagonal stops the run at once.
            size_t index_a = start_a + 1;
            if (!next_is_below)
            {
                while (index_a < size_a && (distanceOf(index_a, start_b) < max_on_diagonal || index_a < previous_end_a))
                    ++index_a;
                column_end[start_b] = static_cast<UInt32>(index_a);
                cells += index_a - start_a - 1;
            }
            previous_end_a = index_a;

            /// Along the row.
            size_t index_b = start_b + 1;
            if (!next_is_right)
            {
                while (index_b < size_b && (distanceOf(start_a, index_b) < max_on_diagonal || index_b < previous_end_b))
                    ++index_b;
                row_end[start_a] = static_cast<UInt32>(index_b);
                cells += index_b - start_b - 1;
            }
            previous_end_b = index_b;

            /// The cells of the two runs.
            checkInterrupt(index_a - start_a + index_b - start_b);

            if (cells > max_cells)
                throw Exception(
                    ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                    "Too many pairs of points to compare for the Frechet distance of sequences of {} and {} points (the limit is {})",
                    size_a, size_b, max_cells);
        }
    }

    Float64 findDistance()
    {
        /// The values of the cells of the previous row and of the current one; infinity where a cell is not examined.
        Vector<Float64> previous(size_b, infinity);
        Vector<Float64> current(size_b, infinity);
        /// The cells of these rows that have values.
        Vector<UInt32> previous_cells;
        Vector<UInt32> current_cells;
        /// The columns to the left of the diagonal whose runs reach the current row, in the increasing order.
        Vector<UInt32> columns;
        size_t columns_seen = 0;

        size_t k = 0;
        for (size_t index_a = 0; index_a < size_a; ++index_a)
        {
            /// The first cell of the diagonal in this row.
            while (diagonal_a[k] < index_a)
                ++k;
            const size_t first_b = diagonal_b[k];

            /// The runs of the columns that have ended are dropped; the columns that the diagonal has left are added.
            size_t kept = 0;
            for (UInt32 column : columns)
                if (column_end[column] > index_a)
                {
                    columns[kept] = column;
                    ++kept;
                }
            columns.resize(kept);
            for (; columns_seen < first_b; ++columns_seen)
                if (column_end[columns_seen] > index_a)
                    columns.push_back(static_cast<UInt32>(columns_seen));

            auto process = [&](size_t index_b)
            {
                const Float64 distance = distanceOf(index_a, index_b);
                Float64 before = distance;
                if (index_a > 0 && index_b > 0)
                    before = std::min({previous[index_b - 1], previous[index_b], current[index_b - 1]});
                else if (index_a > 0)
                    before = previous[0];
                else if (index_b > 0)
                    before = current[index_b - 1];

                current[index_b] = before > distance ? before : distance;
                current_cells.push_back(static_cast<UInt32>(index_b));
            };

            /// The cells of a row: up to the size of the other line in the worst case.
            checkInterrupt(columns.size() + (row_end[index_a] > first_b ? row_end[index_a] - first_b : 0) + 1);
            for (UInt32 column : columns)
                process(column);
            for (size_t index_b = first_b; index_b < row_end[index_a]; ++index_b)
                process(index_b);

            for (UInt32 cell : previous_cells)
                previous[cell] = infinity;
            previous_cells.clear();
            previous.swap(current);
            previous_cells.swap(current_cells);
        }
        return previous[size_b - 1];
    }
};

std::optional<Float64> frechetDistanceImpl(const GeometryView & a, const GeometryView & b, size_t sub_segments)
{
    VertexSequence sequence_a(a, sub_segments);
    VertexSequence sequence_b(b, sub_segments);
    const size_t size_a = sequence_a.size();
    const size_t size_b = sequence_b.size();
    if (size_a == 0 || size_b == 0)
        return std::nullopt;

    /// The memory is proportional to the number of the points.
    constexpr size_t max_points = 5'000'000;
    if (size_a > max_points || size_b > max_points)
        throw Exception(
            ErrorCodes::TOO_LARGE_ARRAY_SIZE,
            "Too many points for the Frechet distance: {} and {} (the limit is {})", size_a, size_b, max_points);

    Vector<Point> points_a(size_a);
    Vector<Point> points_b(size_b);
    sequence_a.rewind();
    for (size_t i = 0; i < size_a; ++i)
    {
        checkInterruptAtStep(i);
        sequence_a.next(points_a[i]);
    }
    sequence_b.rewind();
    for (size_t i = 0; i < size_b; ++i)
    {
        checkInterruptAtStep(i);
        sequence_b.next(points_b[i]);
    }

    return FrechetSearch(points_a, points_b).run();
}


/// The nearest pair of a vertex and another vertex or a segment that the vertex is not an end of.
void findMinimumClearance(const GeometryView & geometry, Search & search)
{
    Prepared prepared(geometry);
    search.slack = 32 * std::numeric_limits<Float64>::epsilon() * prepared.max_abs;

    for (const Part & part : geometry.parts)
    {
        for (size_t i = 0; i < part.size; ++i)
        {
            checkInterrupt();
            const Point & vertex = part.data[i];
            const Box box(vertex, vertex);
            for (Chain & chain : prepared.usedChains())
            {
                scanChain(box, chain, true, search, [&](size_t index, Candidate & candidate)
                {
                    candidate.on_query = vertex;
                    if (chain.is_points)
                    {
                        if (chain.data[index] == vertex)
                            return false;
                        candidate.on_element = chain.data[index];
                        candidate.distance = pointDistance(vertex, candidate.on_element);
                        return true;
                    }

                    /// Of a segment that starts or ends in the vertex the other end counts, as another vertex.
                    const Point & a = chain.data[index];
                    const Point & b = chain.data[index + 1];
                    if (a == vertex || b == vertex)
                    {
                        const Point & other = a == vertex ? b : a;
                        if (other == vertex)
                            return false;
                        candidate.on_element = other;
                        candidate.distance = pointDistance(vertex, other);
                        return true;
                    }

                    candidate.distance = pointSegment(vertex, a, b, SegmentMeasure::CrossAndPoint, candidate.on_element);
                    return true;
                });

                if (search.done())
                    return;
            }
        }
    }
}

std::optional<Float64> nearestDistance(Prepared & a, Prepared & b)
{
    Search search;
    if (!findNearest(a, b, false, 0, search))
        return std::nullopt;
    return search.best;
}

bool nearestPoint(Prepared & a, Prepared & b, Point & result)
{
    Search search;
    if (!findNearest(a, b, true, 0, search))
        return false;
    result = search.first;
    return true;
}

bool nearestLine(Prepared & a, Prepared & b, Geometry & result)
{
    result.clear(GeometryType::LineString);
    Search search;
    if (!findNearest(a, b, true, 0, search))
        return false;
    writeLine(search.first, search.second, result);
    return true;
}

bool withinDistance(Prepared & a, Prepared & b, Float64 distance)
{
    checkDistanceArgument(distance);
    if (std::isnan(distance))
        return false;

    /// Only what is within the distance is looked for: the elements whose boxes are farther are not compared at all,
    /// as with the comparison of the expanded boxes that PostGIS does before the function.
    Search search;
    search.best = std::nextafter(distance, infinity);
    if (!findNearest(a, b, false, distance, search))
        return false;
    return search.best <= distance;
}

/// `a` is the geometry of `prepared`. `inside_coverage` is made when it is needed for the first time.
bool fullyWithinDistance(
    Prepared & prepared, const GeometryView & a, const GeometryView & b, Float64 distance, std::unique_ptr<InsideCoverage> & inside_coverage)
{
    checkDistanceArgument(distance);
    if (std::isnan(distance))
        return false;

    if (prepared.empty() || isEmpty(b))
        return false;

    SegmentCoverage coverage(prepared, distance);

    if (b.dimension == Dimension::Pointlike)
    {
        for (const Part & part : b.parts)
            for (size_t i = 0; i < part.size; ++i)
                if (!coverage.coversPoint(part.data[i]))
                    return false;
        return true;
    }

    if (!coversLines(coverage, b.parts))
        return false;

    /// The boundaries of the polygons are within the distance; what is left is their inside.
    if (b.dimension != Dimension::Areal || distance == infinity || isOfTwoConvexPieces(prepared) || coverage.coversByOnePoint(b))
        return true;

    if (!inside_coverage)
        inside_coverage = std::make_unique<InsideCoverage>();
    return inside_coverage->covers(prepared, coverage, a, b, distance);
}

std::optional<Float64> farthestDistance(HullSide & a, HullSide & b)
{
    FarthestPair pair;
    if (!findFarthest(a, b, pair))
        return std::nullopt;
    return pair.distance;
}

bool farthestLine(HullSide & a, HullSide & b, Geometry & result)
{
    result.clear(GeometryType::LineString);
    FarthestPair pair;
    if (!findFarthest(a, b, pair))
        return false;
    writeLine(pair.first, pair.second, result);
    return true;
}

}


std::optional<Float64> distanceBetween(const GeometryView & a, const GeometryView & b)
{
    Prepared prepared_a(a);
    Prepared prepared_b(b);
    return nearestDistance(prepared_a, prepared_b);
}

bool closestPoint(const GeometryView & a, const GeometryView & b, Point & result)
{
    Prepared prepared_a(a);
    Prepared prepared_b(b);
    return nearestPoint(prepared_a, prepared_b, result);
}

bool shortestLine(const GeometryView & a, const GeometryView & b, Geometry & result)
{
    Prepared prepared_a(a);
    Prepared prepared_b(b);
    return nearestLine(prepared_a, prepared_b, result);
}

bool isWithinDistance(const GeometryView & a, const GeometryView & b, Float64 distance)
{
    Prepared prepared_a(a);
    Prepared prepared_b(b);
    return withinDistance(prepared_a, prepared_b, distance);
}

bool isFullyWithinDistance(const GeometryView & a, const GeometryView & b, Float64 distance)
{
    Prepared prepared(a);
    std::unique_ptr<InsideCoverage> inside_coverage;
    return fullyWithinDistance(prepared, a, b, distance, inside_coverage);
}

std::optional<bool> pointInsideCircle(const GeometryView & point, Float64 center_x, Float64 center_y, Float64 radius)
{
    if (point.type != GeometryType::Point)
        return std::nullopt;

    for (const Part & part : point.parts)
    {
        if (part.size == 0)
            continue;

        /// The center is given by numbers, which can be of another magnitude than the point is. If the squares
        /// of the differences are not numbers or have lost their digits, the distance is calculated without them.
        const Point center(center_x, center_y);
        const Float64 distance = pointDistance(part.data[0], center);
        if (TopologyDetail::isUsualLength(distance)) [[likely]]
            return distance < radius;
        return std::hypot(part.data[0].x - center.x, part.data[0].y - center.y) < radius;
    }
    return std::nullopt;
}

std::optional<Float64> maxDistance(const GeometryView & a, const GeometryView & b)
{
    Ring ring;
    HullSide side_a;
    HullSide side_b;
    makeHullSide(a, ring, side_a);
    makeHullSide(b, ring, side_b);
    return farthestDistance(side_a, side_b);
}

std::optional<Float64> maxDistance(const GeometryView & geometry)
{
    return maxDistance(geometry, geometry);
}

bool longestLine(const GeometryView & a, const GeometryView & b, Geometry & result)
{
    Ring ring;
    HullSide side_a;
    HullSide side_b;
    makeHullSide(a, ring, side_a);
    makeHullSide(b, ring, side_b);
    return farthestLine(side_a, side_b, result);
}

bool longestLine(const GeometryView & geometry, Geometry & result)
{
    return longestLine(geometry, geometry, result);
}

std::optional<Float64> hausdorffDistance(const GeometryView & a, const GeometryView & b)
{
    return hausdorffDistanceImpl(a, b, 1);
}

std::optional<Float64> hausdorffDistance(const GeometryView & a, const GeometryView & b, Float64 densify_fraction)
{
    /// As in PostGIS, the fraction is not looked at if there is nothing to measure.
    if (isEmpty(a) || isEmpty(b))
        return std::nullopt;
    if (!(densify_fraction > 0 && densify_fraction <= 1))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The fraction to densify by must be in the range (0, 1], got {}", densify_fraction);
    return hausdorffDistanceImpl(a, b, subSegmentCount(densify_fraction));
}

std::optional<Float64> frechetDistance(const GeometryView & a, const GeometryView & b)
{
    return frechetDistanceImpl(a, b, 1);
}

std::optional<Float64> frechetDistance(const GeometryView & a, const GeometryView & b, Float64 densify_fraction)
{
    if (isEmpty(a) || isEmpty(b))
        return std::nullopt;
    if (densify_fraction <= 0)
        return frechetDistanceImpl(a, b, 1);
    if (!(densify_fraction > 0.001 && densify_fraction <= 1))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "The fraction to densify by must be in the range (0.001, 1], got {}", densify_fraction);
    return frechetDistanceImpl(a, b, subSegmentCount(densify_fraction));
}

Float64 minimumClearance(const GeometryView & geometry)
{
    Search search;
    findMinimumClearance(geometry, search);
    return search.best;
}

void minimumClearanceLine(const GeometryView & geometry, Geometry & result)
{
    result.clear(GeometryType::LineString);
    Search search;
    findMinimumClearance(geometry, search);
    if (search.best != infinity)
        writeLine(search.first, search.second, result);
}


struct PreparedDistance::Impl
{
    static constexpr size_t nothing_kept = 2;
    size_t kept_position = nothing_kept;

    /// The copy of the kept geometry and what has been built for it. It stays when no argument is kept,
    /// in case the same geometry is kept again.
    bool has_copy = false;
    Vector<Point> kept_points;
    Vector<Part> kept_parts;
    GeometryView kept_view;
    Prepared kept;
    HullSide kept_hull;
    bool kept_hull_is_made = false;
    /// For `isFullyWithinDistance`: made when the inside of polygons is tested for the first time.
    std::unique_ptr<InsideCoverage> inside_coverage;

    /// The memory for the arguments that are not kept, by their positions.
    std::array<Prepared, 2> prepared;
    std::array<HullSide, 2> hulls;
    Ring ring;

    [[nodiscard]] bool isCopyOf(const GeometryView & geometry) const
    {
        if (!has_copy || geometry.type != kept_view.type || geometry.dimension != kept_view.dimension
            || geometry.parts.size() != kept_parts.size())
            return false;

        for (size_t i = 0; i < kept_parts.size(); ++i)
        {
            checkInterrupt();
            const Part & part = geometry.parts[i];
            const Part & kept_part = kept_parts[i];
            if (part.size != kept_part.size || part.starts_polygon != kept_part.starts_polygon
                || (part.size != 0 && std::memcmp(part.data, kept_part.data, part.size * sizeof(Point)) != 0))
                return false;
            checkInterruptAfterPass(part.size);
        }
        return true;
    }

    void copy(const GeometryView & geometry)
    {
        /// There is no copy until all of it is made: the copying looks at the query, and that can throw.
        has_copy = false;
        kept_points.clear();
        kept_points.reserve(pointCount(geometry));
        for (const Part & part : geometry.parts)
        {
            checkInterrupt();
            appendWithInterrupt(kept_points, part.data, part.data + part.size);
        }

        kept_parts.clear();
        kept_parts.reserve(geometry.parts.size());
        size_t offset = 0;
        for (const Part & part : geometry.parts)
        {
            Part & kept_part = kept_parts.emplace_back(part);
            kept_part.data = kept_points.data() + offset;
            offset += part.size;
        }
        checkInterruptAfterPass(geometry.parts.size());

        kept_view = GeometryView{geometry.dimension, std::span<const Part>(kept_parts.data(), kept_parts.size()), geometry.type};
        kept.assign(kept_view);
        kept_hull_is_made = false;
        if (inside_coverage)
            inside_coverage->forget();
        has_copy = true;
    }

    /// By value: a view is a few words, and a reference to the parameter could outlive a temporary.
    [[nodiscard]] GeometryView view(size_t position, const GeometryView & geometry) const
    {
        return position == kept_position ? kept_view : geometry;
    }

    Prepared & side(size_t position, const GeometryView & geometry)
    {
        if (position == kept_position)
            return kept;
        prepared[position].assign(geometry);
        return prepared[position];
    }

    HullSide & hullSide(size_t position, const GeometryView & geometry)
    {
        if (position != kept_position)
        {
            makeHullSide(geometry, ring, hulls[position]);
            return hulls[position];
        }

        if (!kept_hull_is_made)
        {
            makeHullSide(kept_view, ring, kept_hull);
            kept_hull_is_made = true;
        }
        return kept_hull;
    }
};

PreparedDistance::PreparedDistance() : impl(std::make_unique<Impl>())
{
}

PreparedDistance::~PreparedDistance() = default;

void PreparedDistance::keep(const GeometryView & geometry, size_t position)
{
    if (position > 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The position of the kept geometry is 0 or 1, got {}", position);

    if (!impl->isCopyOf(geometry))
        impl->copy(geometry);
    impl->kept_position = position;
}

void PreparedDistance::keepNothing()
{
    impl->kept_position = Impl::nothing_kept;
}

std::optional<Float64> PreparedDistance::distanceBetween(const GeometryView & a, const GeometryView & b)
{
    Prepared & prepared_a = impl->side(0, a);
    Prepared & prepared_b = impl->side(1, b);
    return nearestDistance(prepared_a, prepared_b);
}

bool PreparedDistance::closestPoint(const GeometryView & a, const GeometryView & b, Point & result)
{
    Prepared & prepared_a = impl->side(0, a);
    Prepared & prepared_b = impl->side(1, b);
    return nearestPoint(prepared_a, prepared_b, result);
}

bool PreparedDistance::shortestLine(const GeometryView & a, const GeometryView & b, Geometry & result)
{
    Prepared & prepared_a = impl->side(0, a);
    Prepared & prepared_b = impl->side(1, b);
    return nearestLine(prepared_a, prepared_b, result);
}

bool PreparedDistance::isWithinDistance(const GeometryView & a, const GeometryView & b, Float64 distance)
{
    Prepared & prepared_a = impl->side(0, a);
    Prepared & prepared_b = impl->side(1, b);
    return withinDistance(prepared_a, prepared_b, distance);
}

bool PreparedDistance::isFullyWithinDistance(const GeometryView & a, const GeometryView & b, Float64 distance)
{
    /// What has been found for the first geometry stays only while it is the kept one.
    if (impl->inside_coverage && impl->kept_position != 0)
        impl->inside_coverage->forget();
    return fullyWithinDistance(impl->side(0, a), impl->view(0, a), impl->view(1, b), distance, impl->inside_coverage);
}

std::optional<Float64> PreparedDistance::maxDistance(const GeometryView & a, const GeometryView & b)
{
    HullSide & side_a = impl->hullSide(0, a);
    HullSide & side_b = impl->hullSide(1, b);
    return farthestDistance(side_a, side_b);
}

bool PreparedDistance::longestLine(const GeometryView & a, const GeometryView & b, Geometry & result)
{
    HullSide & side_a = impl->hullSide(0, a);
    HullSide & side_b = impl->hullSide(1, b);
    return farthestLine(side_a, side_b, result);
}

}

}
