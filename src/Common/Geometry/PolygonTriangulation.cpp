#include <Common/Geometry/PolygonTriangulation.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/PackedTreeSize.h>
#include <Common/Geometry/Predicates.h>
#include <Common/Geometry/TopologyScaling.h>
#include <Common/Geometry/TriangulationPredicates.h>

#include <base/defines.h>

#include <algorithm>
#include <bit>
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

/// The order of points: by `x`, then by `y`.
bool lessXY(const Point & a, const Point & b)
{
    return a.x < b.x || (a.x == b.x && a.y < b.y);
}

Box boxOf(const Point & a, const Point & b)
{
    return Box(Point(std::min(a.x, b.x), std::min(a.y, b.y)), Point(std::max(a.x, b.x), std::max(a.y, b.y)));
}

/// The box that intersects nothing.
Box emptyBox()
{
    constexpr Float64 infinity = std::numeric_limits<Float64>::infinity();
    return Box(Point(infinity, infinity), Point(-infinity, -infinity));
}

bool boxesIntersect(const Box & a, const Box & b)
{
    return a.min_corner.x <= b.max_corner.x && b.min_corner.x <= a.max_corner.x && a.min_corner.y <= b.max_corner.y
        && b.min_corner.y <= a.max_corner.y;
}

void expandBox(Box & box, const Box & other)
{
    box.min_corner.x = std::min(box.min_corner.x, other.min_corner.x);
    box.min_corner.y = std::min(box.min_corner.y, other.min_corner.y);
    box.max_corner.x = std::max(box.max_corner.x, other.max_corner.x);
    box.max_corner.y = std::max(box.max_corner.y, other.max_corner.y);
}

int signOf(Float64 value)
{
    return (value > 0) - (value < 0);
}


/// A hierarchy of bounding boxes over a sequence of items, in the order of the sequence: a node bounds 16 consecutive
/// items or nodes. The consecutive vertices and segments of a ring are near to each other, so the boxes are tight
/// without any sorting. An item can be removed: a node without items is skipped.
class SequenceIndex
{
public:
    static constexpr size_t node_size = 16;

    /// `box_of(i)` is the box of the item `i` (`emptyBox` for an item that is never found).
    template <typename BoxOf>
    void build(size_t count, bool with_removal, BoxOf && box_of)
    {
        item_count = count;
        bounds.clear();
        live.clear();
        level_offsets.clear();
        level_offsets.push_back(0);

        size_t level_count = (count + node_size - 1) / node_size;
        bounds.reserve(packedTreeNodeCount(level_count, node_size));
        for (size_t node = 0; node < level_count; ++node)
        {
            checkInterrupt();
            const size_t begin = node * node_size;
            const size_t end = std::min(count, begin + node_size);
            Box bound = emptyBox();
            for (size_t i = begin; i < end; ++i)
                expandBox(bound, box_of(i));
            bounds.push_back(bound);
            if (with_removal)
                live.push_back(static_cast<UInt32>(end - begin));
        }

        size_t level_begin = 0;
        while (level_count > 1)
        {
            level_offsets.push_back(bounds.size());
            const size_t next_count = (level_count + node_size - 1) / node_size;
            for (size_t node = 0; node < next_count; ++node)
            {
                checkInterrupt();
                const size_t begin = level_begin + node * node_size;
                const size_t end = std::min(level_begin + level_count, begin + node_size);
                Box bound = emptyBox();
                UInt32 items = 0;
                for (size_t child = begin; child < end; ++child)
                {
                    expandBox(bound, bounds[child]);
                    if (with_removal)
                        items += live[child];
                }
                bounds.push_back(bound);
                if (with_removal)
                    live.push_back(items);
            }
            level_begin = level_offsets.back();
            level_count = next_count;
        }
        level_offsets.push_back(bounds.size());
    }

    /// Calls `callback(i)` for the items of the nodes whose boxes intersect the box (the callback tests the item itself),
    /// until a call returns true. Returns whether a call returned true.
    template <typename Callback>
    bool query(const Box & box, Callback && callback) const
    {
        if (item_count == 0)
            return false;
        return visit(level_offsets.size() - 2, 0, box, callback);
    }

    void remove(size_t item)
    {
        size_t node = item;
        for (size_t level = 0; level + 1 < level_offsets.size(); ++level)
        {
            node /= node_size;
            --live[level_offsets[level] + node];
        }
    }

private:
    size_t item_count = 0;
    Vector<Box> bounds;
    /// The number of items under every node that are not removed (empty if nothing is going to be removed).
    Vector<UInt32> live;
    /// The nodes of the level `i` are `bounds[level_offsets[i] .. level_offsets[i + 1])`; the last level is one node.
    Vector<size_t> level_offsets;

    /// The depth of the recursion is the number of levels: at most 8 for 2^32 items.
    template <typename Callback>
    bool visit(size_t level, size_t node, const Box & box, Callback & callback) const
    {
        const size_t index = level_offsets[level] + node;
        if (!live.empty() && live[index] == 0)
            return false;
        if (!boxesIntersect(bounds[index], box))
            return false;

        /// A box that is as large as the polygon has all the items inside: the test of one ear of a star
        /// looks at every vertex of it.
        checkInterrupt();

        const size_t begin = node * node_size;
        if (level == 0)
        {
            const size_t end = std::min(item_count, begin + node_size);
            for (size_t i = begin; i < end; ++i)
                if (callback(i))
                    return true;
            return false;
        }

        const size_t child_count = level_offsets[level] - level_offsets[level - 1];
        const size_t end = std::min(child_count, begin + node_size);
        for (size_t child = begin; child < end; ++child)
            if (visit(level - 1, child, box, callback))
                return true;
        return false;
    }
};


/// How two segments meet, by the exact orientation of their ends (the cases of the line intersector of JTS).
enum class Meet : UInt8
{
    No,
    /// In one point that is an end of both segments.
    CommonEnd,
    /// In one point that is an end of the second segment and is inside the first one.
    FirstEndOfSecondOnFirst,
    SecondEndOfSecondOnFirst,
    /// In one point that is an end of the first segment and is inside the second one.
    FirstEndOfFirstOnSecond,
    SecondEndOfFirstOnSecond,
    /// In one point inside both segments.
    Proper,
    /// The segments are on one line and have more than one point in common.
    Overlap,
};

bool inBox(const Point & p, const Point & a, const Point & b)
{
    return p.x >= std::min(a.x, b.x) && p.x <= std::max(a.x, b.x) && p.y >= std::min(a.y, b.y) && p.y <= std::max(a.y, b.y);
}

Meet meetOfSegments(const Point & p1, const Point & p2, const Point & q1, const Point & q2)
{
    if (!boxesIntersect(boxOf(p1, p2), boxOf(q1, q2)))
        return Meet::No;

    const int pq1 = sideExact(p1, p2, q1);
    const int pq2 = sideExact(p1, p2, q2);
    if ((pq1 > 0 && pq2 > 0) || (pq1 < 0 && pq2 < 0))
        return Meet::No;

    const int qp1 = sideExact(q1, q2, p1);
    const int qp2 = sideExact(q1, q2, p2);
    if ((qp1 > 0 && qp2 > 0) || (qp1 < 0 && qp2 < 0))
        return Meet::No;

    if (pq1 == 0 && pq2 == 0 && qp1 == 0 && qp2 == 0)
    {
        /// On one line: the common part is found by the boxes. It is one point only if it is an end of both segments.
        const bool q1_in_p = inBox(q1, p1, p2);
        const bool q2_in_p = inBox(q2, p1, p2);
        const bool p1_in_q = inBox(p1, q1, q2);
        const bool p2_in_q = inBox(p2, q1, q2);

        if ((q1_in_p && q2_in_p) || (p1_in_q && p2_in_q))
            return Meet::Overlap;
        if (q1_in_p && p1_in_q)
            return q1 == p1 && !q2_in_p && !p2_in_q ? Meet::CommonEnd : Meet::Overlap;
        if (q1_in_p && p2_in_q)
            return q1 == p2 && !q2_in_p && !p1_in_q ? Meet::CommonEnd : Meet::Overlap;
        if (q2_in_p && p1_in_q)
            return q2 == p1 && !q1_in_p && !p2_in_q ? Meet::CommonEnd : Meet::Overlap;
        if (q2_in_p && p2_in_q)
            return q2 == p2 && !q1_in_p && !p1_in_q ? Meet::CommonEnd : Meet::Overlap;
        return Meet::No;
    }

    if (pq1 == 0 || pq2 == 0 || qp1 == 0 || qp2 == 0)
    {
        if (p1 == q1 || p1 == q2 || p2 == q1 || p2 == q2)
            return Meet::CommonEnd;
        if (pq1 == 0)
            return Meet::FirstEndOfSecondOnFirst;
        if (pq2 == 0)
            return Meet::SecondEndOfSecondOnFirst;
        if (qp1 == 0)
            return Meet::FirstEndOfFirstOnSecond;
        return Meet::SecondEndOfFirstOnSecond;
    }

    return Meet::Proper;
}

/// The point where two segments that cross each other meet. It is needed only for polygons that are not valid
/// (the rings of a valid polygon do not cross), so it is calculated without special care, but it is always
/// in the boxes of both segments.
Point crossingPoint(const Point & p1, const Point & p2, const Point & q1, const Point & q2)
{
    const Float64 px = p2.x - p1.x;
    const Float64 py = p2.y - p1.y;
    const Float64 qx = q2.x - q1.x;
    const Float64 qy = q2.y - q1.y;
    const Float64 denominator = px * qy - py * qx;
    const Float64 t = ((q1.x - p1.x) * qy - (q1.y - p1.y) * qx) / denominator;

    Point res(p1.x + t * px, p1.y + t * py);
    if (!(std::isfinite(res.x) && std::isfinite(res.y)))
        res = p1;

    const Box box_p = boxOf(p1, p2);
    const Box box_q = boxOf(q1, q2);
    res.x = std::clamp(res.x, std::max(box_p.min_corner.x, box_q.min_corner.x), std::min(box_p.max_corner.x, box_q.max_corner.x));
    res.y = std::clamp(res.y, std::max(box_p.min_corner.y, box_q.min_corner.y), std::min(box_p.max_corner.y, box_q.max_corner.y));
    return res;
}

/// The orientation of a closed ring, found at its highest point (the algorithm of `Orientation.isCCW` of JTS).
/// A ring that is flat or folded at its top is not counterclockwise.
bool isCounterclockwise(PointsView ring)
{
    if (ring.size() < 4)
        return false;
    const size_t count = ring.size() - 1;

    /// The highest point that ends a rising segment.
    Point up_high = ring[0];
    Point up_low;
    Float64 previous_y = up_high.y;
    size_t up_high_index = 0;
    for (size_t i = 1; i <= count; ++i)
    {
        checkInterruptAtStep(i);
        const Float64 y = ring[i].y;
        if (y > previous_y && y >= up_high.y)
        {
            up_high = ring[i];
            up_high_index = i;
            up_low = ring[i - 1];
        }
        previous_y = y;
    }
    if (up_high_index == 0)
        return false;

    /// The next point that is lower: the end of the falling segment after the top.
    size_t down_low_index = up_high_index;
    for (size_t step = 0; step <= count; ++step)
    {
        checkInterruptAtStep(step);
        down_low_index = (down_low_index + 1) % count;
        if (down_low_index == up_high_index || ring[down_low_index].y != up_high.y)
            break;
    }

    const Point & down_low = ring[down_low_index];
    const Point & down_high = ring[down_low_index > 0 ? down_low_index - 1 : count - 1];

    if (up_high == down_high)
    {
        /// A pointed cap.
        if (up_low == up_high || down_low == up_high || up_low == down_low)
            return false;
        return sideExact(up_low, up_high, down_low) > 0;
    }

    /// A flat cap: the direction of the flat segment tells.
    return down_high.x - up_high.x < 0;
}

/// The quadrant of the direction from the origin to the point: 0 is north-east, then counterclockwise.
/// -1 if the points are equal.
int quadrantOf(const Point & origin, const Point & p)
{
    if (p.x == origin.x && p.y == origin.y)
        return -1;
    if (p.x >= origin.x)
        return p.y >= origin.y ? 0 : 3;
    return p.y >= origin.y ? 1 : 2;
}

/// The angle of the direction to `p` is greater than the angle of the direction to `q` (the angles are from the
/// positive direction of `x`, counterclockwise, in [0, 2 pi)).
bool isAngleGreater(const Point & origin, const Point & p, const Point & q)
{
    const int quadrant_p = quadrantOf(origin, p);
    const int quadrant_q = quadrantOf(origin, q);
    if (quadrant_p > quadrant_q)
        return true;
    if (quadrant_p < quadrant_q)
        return false;
    return sideExact(origin, q, p) > 0;
}

/// The segment from the vertex `node` of a ring to the point `b` goes into the interior of the ring, which is on the
/// right of the path `a0`, `node`, `a1`. -1 if a point is equal to `node`, so that a direction is not defined.
int isInteriorSegment(const Point & node, const Point & a0, const Point & a1, const Point & b)
{
    if (a0 == node || a1 == node || b == node)
        return -1;

    const Point * low = &a0;
    const Point * high = &a1;
    bool is_interior_between = true;
    if (isAngleGreater(node, *low, *high))
    {
        std::swap(low, high);
        is_interior_between = false;
    }

    const bool is_between = isAngleGreater(node, b, *low) && !isAngleGreater(node, b, *high);
    return is_between == is_interior_between;
}

/// The point is in the triangle or on its border. The triangle is clockwise.
bool triangleCovers(const Point & a, const Point & b, const Point & c, const Point & p)
{
    return sideExact(a, b, p) <= 0 && sideExact(b, c, p) <= 0 && sideExact(c, a, p) <= 0;
}

class PolygonTriangulator
{
public:
    /// Appends the vertices and the triangles of one polygon, whose rings are `rings` (the first one is the exterior ring).
    /// `is_any`: the caller needs some triangulation, not the one of PostGIS. Then the ears are cut in another order
    /// (so the time is not quadratic for long corridors), and the triangulation is not improved.
    void triangulate(
        std::span<const Part> rings,
        bool is_any,
        Vector<Point> & out_vertices,
        Vector<UInt32> & out_triangles,
        Vector<UInt32> * out_neighbors)
    {
        if (!extractRings(rings))
            return;

        const bool has_holes = ring_ends.size() > 1;
        if (has_holes)
            nodeRings();

        assignIds();
        if (has_holes)
            joinHoles();
        else
            ring_vertex.assign(point_id.begin(), point_id.begin() + (ring_ends[0] - 1));

        /// PostGIS keeps the repeated points of a ring, and its result depends on them. Another order of the ears
        /// does not always get past them, and nothing but that result needs them.
        if (is_any)
            removeRepeatedRingVertices();

        triangles.clear();
        if (is_any)
            clipEarsInAnyOrder();
        else
            clipEars();
        if (triangles.empty())
            return;

        if (!is_any || out_neighbors)
            buildNeighbors();
        if (!is_any)
            improve();

        if (out_vertices.size() + unique_points.size() > std::numeric_limits<UInt32>::max() - 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many vertices for the triangulation of a polygon");

        const UInt32 vertex_base = static_cast<UInt32>(out_vertices.size());
        const UInt32 triangle_base = static_cast<UInt32>(out_triangles.size() / 3);
        appendWithInterrupt(out_vertices, unique_points);
        /// The triangles of millions of polygons are gigabytes: the arrays grow with looks at the query.
        reserveMoreWithInterrupt(out_triangles, triangles.size());
        for (size_t i = 0; i < triangles.size(); ++i)
        {
            checkInterruptAtStep(i);
            out_triangles.push_back(vertex_base + triangles[i]);
        }
        if (out_neighbors)
        {
            reserveMoreWithInterrupt(*out_neighbors, neighbors.size());
            for (size_t i = 0; i < neighbors.size(); ++i)
            {
                checkInterruptAtStep(i);
                out_neighbors->push_back(neighbors[i] == none ? none : triangle_base + neighbors[i]);
            }
        }
    }

private:
    /// The rings: oriented (the exterior ring clockwise, the holes counterclockwise), closed, the holes sorted;
    /// after `nodeRings` with the points where they touch each other. All rings in one array.
    Vector<Point> points;
    Vector<size_t> ring_ends;
    Vector<Point> noded_points;
    Vector<size_t> noded_ring_ends;
    /// The ring of every point.
    Vector<UInt32> point_ring;
    /// The ring has a point in common with another ring.
    Vector<UInt8> ring_touches;

    struct Hole
    {
        size_t part;
        Box box;
    };
    Vector<Hole> holes;

    struct Node
    {
        /// The segment from the point of this index to the next one.
        size_t segment;
        Point point;
    };
    Vector<Node> nodes;

    /// The index of the segments of the rings: the item `i` is the segment from the point `i` to the next one.
    SequenceIndex segment_index;

    /// The distinct points in the order of `lessXY`, and for every point of the rings its place there:
    /// the identifier of a vertex.
    Vector<Point> unique_points;
    Vector<UInt32> point_id;
    Vector<UInt32> order;

    /// The ring that the holes are joined to, as a circular list of positions: the first one is 0.
    Vector<UInt32> link_vertex;
    Vector<UInt32> link_next;
    Vector<UInt32> link_previous;
    /// The positions of one vertex are a list: `vertex_position` is its head and `link_same` leads to the next one.
    Vector<UInt32> link_same;
    Vector<UInt32> vertex_position;
    /// The vertices that are in the joined ring, as a set of bits in the order of the vertices.
    Vector<UInt64> joined;

    struct Candidate
    {
        UInt32 position;
        int status;
    };
    Vector<Candidate> candidates;

    /// The joined ring for the cutting of ears: the vertex of every position.
    Vector<UInt32> ring_vertex;
    Vector<Point> ring_point;
    Vector<UInt32> next;
    Vector<UInt32> previous;
    /// The other positions of the same vertex, as a circular list.
    Vector<UInt32> same;
    Vector<UInt8> removed;
    SequenceIndex vertex_index;
    /// For `clipEarsInAnyOrder`.
    Vector<UInt32> ear_queue;
    Vector<UInt32> queue_place;

    /// Three vertices per triangle, clockwise; and the triangle on the other side of every edge.
    Vector<UInt32> triangles;
    Vector<UInt32> neighbors;

    /// A hash table of the edges that have a triangle on one side only so far.
    Vector<UInt64> edge_keys;
    Vector<UInt32> edge_triangles;

    Vector<UInt8> triangle_changed;
    Vector<UInt8> edge_tested;

    [[nodiscard]] size_t ringBegin(size_t ring) const { return ring == 0 ? 0 : ring_ends[ring - 1]; }

    /// Appends the ring, closed, in the wanted orientation. Returns the number of its points.
    size_t appendRing(PointsView ring, bool clockwise)
    {
        const size_t begin = points.size();
        appendWithInterrupt(points, ring);
        if (!(ring.front() == ring.back()))
            points.push_back(ring.front());

        const PointsView closed(points.data() + begin, points.size() - begin);
        const bool is_clockwise = !isCounterclockwise(closed);
        if (is_clockwise != clockwise)
            reverseWithInterrupt(points.data() + begin, points.data() + points.size());
        return closed.size();
    }

    bool extractRings(std::span<const Part> rings)
    {
        points.clear();
        ring_ends.clear();
        if (rings.empty() || rings[0].size == 0)
            return false;

        for (const Part & ring : rings)
        {
            checkInterrupt();
            forEachWithInterrupt(ring.points(), [](const Point & point)
            {
                if (!(std::isfinite(point.x) && std::isfinite(point.y)))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "A polygon with a coordinate that is not finite cannot be triangulated");
            });
        }

        if (appendRing(rings[0].points(), true) < 4)
            return false;
        ring_ends.push_back(points.size());

        /// The holes in the order of their boxes: the lowest `x` first. A ring without area has no place among them.
        holes.clear();
        for (size_t i = 1; i < rings.size(); ++i)
        {
            checkInterrupt();
            const size_t closed_size = rings[i].size + (rings[i].size != 0 && !(rings[i].data[0] == rings[i].data[rings[i].size - 1]));
            if (closed_size < 4)
                continue;
            Box box(rings[i].data[0], rings[i].data[0]);
            forEachIndexWithInterrupt(1, rings[i].size, [&](size_t j) { expandBox(box, Box(rings[i].data[j], rings[i].data[j])); });
            holes.push_back(Hole{i, box});
        }

        /// The order is total (the number of the ring is the last key), so it does not depend on the algorithm.
        interruptibleSort(holes.begin(), holes.end(), [](const Hole & a, const Hole & b)
        {
            if (a.box.min_corner.x != b.box.min_corner.x)
                return a.box.min_corner.x < b.box.min_corner.x;
            if (a.box.min_corner.y != b.box.min_corner.y)
                return a.box.min_corner.y < b.box.min_corner.y;
            if (a.box.max_corner.x != b.box.max_corner.x)
                return a.box.max_corner.x < b.box.max_corner.x;
            if (a.box.max_corner.y != b.box.max_corner.y)
                return a.box.max_corner.y < b.box.max_corner.y;
            return a.part < b.part;
        });

        for (const Hole & hole : holes)
        {
            checkInterrupt();
            appendRing(rings[hole.part].points(), false);
            ring_ends.push_back(points.size());
        }

        if (points.size() > std::numeric_limits<UInt32>::max() / 4)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many vertices for the triangulation of a polygon");
        return true;
    }

    [[nodiscard]] bool hasSegment(size_t i) const { return i + 1 < points.size() && point_ring[i + 1] == point_ring[i]; }

    void buildSegmentIndex()
    {
        resizeWithInterrupt(point_ring, points.size());
        for (size_t ring = 0; ring < ring_ends.size(); ++ring)
        {
            checkInterrupt();
            forEachIndexWithInterrupt(ringBegin(ring), ring_ends[ring], [&](size_t i) { point_ring[i] = static_cast<UInt32>(ring); });
        }

        segment_index.build(points.size(), false, [&](size_t i) { return hasSegment(i) ? boxOf(points[i], points[i + 1]) : emptyBox(); });
    }

    /// Finds the points where the rings touch each other: a ring that goes through a vertex of another ring gets
    /// this vertex too, so that a hole that touches the exterior ring or another hole is joined there, without a bridge.
    void nodeRings()
    {
        buildSegmentIndex();
        assignWithInterrupt(ring_touches, ring_ends.size(), 0);
        nodes.clear();

        for (size_t i = 0; i < points.size(); ++i)
        {
            checkInterruptAtStep(i);
            if (!hasSegment(i))
                continue;

            const Point & p1 = points[i];
            const Point & p2 = points[i + 1];
            segment_index.query(boxOf(p1, p2), [&](size_t j)
            {
                if (j <= i || point_ring[j] == point_ring[i] || !hasSegment(j))
                    return false;

                const Point & q1 = points[j];
                const Point & q2 = points[j + 1];
                const Meet meet = meetOfSegments(p1, p2, q1, q2);
                if (meet == Meet::No || meet == Meet::Overlap)
                    return false;

                ring_touches[point_ring[i]] = 1;
                ring_touches[point_ring[j]] = 1;
                switch (meet)
                {
                    case Meet::FirstEndOfSecondOnFirst:
                        nodes.push_back(Node{i, q1});
                        break;
                    case Meet::SecondEndOfSecondOnFirst:
                        nodes.push_back(Node{i, q2});
                        break;
                    case Meet::FirstEndOfFirstOnSecond:
                        nodes.push_back(Node{j, p1});
                        break;
                    case Meet::SecondEndOfFirstOnSecond:
                        nodes.push_back(Node{j, p2});
                        break;
                    case Meet::Proper:
                    {
                        const Point crossing = crossingPoint(p1, p2, q1, q2);
                        if (!(crossing == p1) && !(crossing == p2))
                            nodes.push_back(Node{i, crossing});
                        else if (!(crossing == q1) && !(crossing == q2))
                            nodes.push_back(Node{j, crossing});
                        break;
                    }
                    default:
                        break;
                }
                return false;
            });
        }

        /// The nodes of a segment in the order along it.
        interruptibleSort(nodes.begin(), nodes.end(), [&](const Node & a, const Node & b)
        {
            if (a.segment != b.segment)
                return a.segment < b.segment;
            const int direction_x = signOf(points[a.segment + 1].x - points[a.segment].x);
            const int direction_y = signOf(points[a.segment + 1].y - points[a.segment].y);
            const Float64 ax = direction_x * a.point.x;
            const Float64 bx = direction_x * b.point.x;
            if (ax != bx)
                return ax < bx;
            return direction_y * a.point.y < direction_y * b.point.y;
        });

        /// The rings are written anew with their nodes and without repeated points. The oracle does so for every ring of
        /// a polygon with holes, also when no ring touches another one (JTS does it for the rings with nodes only),
        /// while a polygon without holes keeps its repeated points.
        noded_points.clear();
        noded_ring_ends.clear();
        size_t node = 0;
        for (size_t ring = 0; ring < ring_ends.size(); ++ring)
        {
            checkInterrupt();
            const size_t begin = ringBegin(ring);
            const size_t end = ring_ends[ring];
            const size_t noded_begin = noded_points.size();
            auto add = [&](const Point & point)
            {
                if (noded_points.size() == noded_begin || !(noded_points.back() == point))
                    noded_points.push_back(point);
            };
            for (size_t i = begin; i < end; ++i)
            {
                checkInterruptAtStep(i);
                add(points[i]);
                for (; node < nodes.size() && nodes[node].segment == i; ++node)
                    add(nodes[node].point);
            }
            /// The oracle refuses such a hole too (with a message about the quadrant of a point).
            if (ring != 0 && noded_points.size() - noded_begin < 2)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot triangulate a polygon that is not valid: a hole is a single point");
            noded_ring_ends.push_back(noded_points.size());
        }

        if (nodes.empty() && noded_points.size() == points.size())
            return;

        points.swap(noded_points);
        ring_ends.swap(noded_ring_ends);
        if (points.size() > std::numeric_limits<UInt32>::max() / 4)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many vertices for the triangulation of a polygon");
        buildSegmentIndex();
    }

    /// Equal points get one identifier: the triangles are connected by the coordinates of their vertices,
    /// so the two sides of a bridge are the same edge.
    void assignIds()
    {
        const size_t count = points.size();
        resizeWithInterrupt(order, count);
        forEachIndexWithInterrupt(0, count, [&](size_t i) { order[i] = static_cast<UInt32>(i); });
        interruptibleSort(order.begin(), order.end(), [&](UInt32 a, UInt32 b) { return lessXY(points[a], points[b]); });

        unique_points.clear();
        resizeWithInterrupt(point_id, count);
        for (size_t i = 0; i < count; ++i)
        {
            checkInterruptAtStep(i);
            const UInt32 index = order[i];
            if (unique_points.empty() || !(unique_points.back() == points[index]))
                unique_points.push_back(points[index]);
            point_id[index] = static_cast<UInt32>(unique_points.size() - 1);
        }
    }

    [[nodiscard]] bool isJoined(UInt32 vertex) const { return (joined[vertex >> 6] >> (vertex & 63)) & 1; }
    void setJoined(UInt32 vertex) { joined[vertex >> 6] |= UInt64(1) << (vertex & 63); }

    /// The greatest joined vertex that is less than `limit`, or `none`.
    [[nodiscard]] UInt32 previousJoined(size_t limit) const
    {
        if (limit == 0)
            return none;
        size_t word = (limit - 1) >> 6;
        const size_t bit = (limit - 1) & 63;
        UInt64 bits = joined[word] & (bit == 63 ? ~UInt64(0) : ((UInt64(1) << (bit + 1)) - 1));
        while (true)
        {
            if (bits)
                return static_cast<UInt32>(word * 64 + 63 - std::countl_zero(bits));
            if (word == 0)
                return none;
            --word;
            bits = joined[word];
        }
    }

    UInt32 addPosition(UInt32 vertex)
    {
        const UInt32 position = static_cast<UInt32>(link_vertex.size());
        link_vertex.push_back(vertex);
        link_next.push_back(position);
        link_previous.push_back(position);
        link_same.push_back(vertex_position[vertex]);
        vertex_position[vertex] = position;
        setJoined(vertex);
        return position;
    }

    UInt32 insertAfter(UInt32 position, UInt32 vertex)
    {
        const UInt32 added = addPosition(vertex);
        const UInt32 after = link_next[position];
        link_next[added] = after;
        link_previous[added] = position;
        link_previous[after] = added;
        link_next[position] = added;
        return added;
    }

    /// The segment between two vertices meets a ring of the polygon in a point that is not an end of both.
    bool meetsBoundary(const Point & p0, const Point & p1)
    {
        return segment_index.query(boxOf(p0, p1), [&](size_t i)
        {
            if (!hasSegment(i))
                return false;
            const Meet meet = meetOfSegments(p0, p1, points[i], points[i + 1]);
            return meet != Meet::No && meet != Meet::CommonEnd;
        });
    }

    /// The vertex of the joined ring to connect the lowest of the leftmost vertices of a hole with: the nearest one
    /// to the left by the order of the points, such that the bridge does not meet the rings.
    UInt32 findJoinableVertex(UInt32 hole_vertex)
    {
        const Point & hole_point = unique_points[hole_vertex];
        const auto after = std::upper_bound(
            unique_points.begin(), unique_points.end(), hole_point.x, [](Float64 x, const Point & point) { return x < point.x; });
        const size_t limit = static_cast<size_t>(after - unique_points.begin());

        UInt32 candidate = previousJoined(limit);
        while (candidate != none && meetsBoundary(hole_point, unique_points[candidate]))
            candidate = previousJoined(candidate);
        if (candidate == none)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Cannot triangulate a polygon that is not valid: unable to find a joinable vertex for a hole");
        return candidate;
    }

    /// The position of the vertex in the joined ring from which the segment to the point goes inside the ring:
    /// the first one in the order of the ring.
    UInt32 findJoinPosition(UInt32 join_vertex, const Point & hole_point)
    {
        candidates.clear();
        for (UInt32 position = vertex_position[join_vertex]; position != none; position = link_same[position])
        {
            const int status = isInteriorSegment(
                unique_points[join_vertex],
                unique_points[link_vertex[link_previous[position]]],
                unique_points[link_vertex[link_next[position]]],
                hole_point);
            if (status != 0)
                candidates.push_back(Candidate{position, status});
        }

        const Candidate * found = nullptr;
        if (candidates.size() == 1)
        {
            found = candidates.data();
        }
        else if (candidates.size() > 1)
        {
            /// It happens only for degenerate rings; the order of the ring decides.
            UInt32 position = 0;
            do
            {
                for (const Candidate & candidate : candidates)
                    if (candidate.position == position)
                        found = &candidate;
                position = link_next[position];
            } while (!found && position != 0);
        }

        if (!found)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot triangulate a polygon that is not valid: unable to find a vertex of the exterior ring to join a hole to");
        if (found->status < 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot triangulate a polygon that is not valid: a repeated point at ({}, {}) where a hole is joined",
                unique_points[join_vertex].x, unique_points[join_vertex].y);
        return found->position;
    }

    /// Inserts the hole into the joined ring after the position: from the vertex of the hole of the index `hole_join`
    /// around the hole and back, and by the bridge back to the vertex of the position, unless the hole touches it.
    void addJoinedHole(UInt32 join_position, size_t hole_begin, size_t hole_size, size_t hole_join)
    {
        const UInt32 join_vertex = link_vertex[join_position];
        const bool is_touching = join_vertex == point_id[hole_begin + hole_join];

        UInt32 position = join_position;
        if (!is_touching)
            position = insertAfter(position, point_id[hole_begin + hole_join]);
        size_t index = hole_join;
        for (size_t i = 0; i < hole_size; ++i)
        {
            checkInterruptAtStep(i);
            index = (index + 1) % hole_size;
            position = insertAfter(position, point_id[hole_begin + index]);
        }
        if (!is_touching)
            insertAfter(position, join_vertex);
    }

    void joinHoles()
    {
        const size_t vertex_count = unique_points.size();
        link_vertex.clear();
        link_next.clear();
        link_previous.clear();
        link_same.clear();
        assignWithInterrupt(vertex_position, vertex_count, none);
        assignWithInterrupt(joined, (vertex_count + 63) / 64, 0);

        /// The exterior ring, without its closing point.
        const size_t shell_size = ring_ends[0] - 1;
        if (shell_size == 0)
        {
            ring_vertex.clear();
            return;
        }
        addPosition(point_id[0]);
        for (size_t i = 1; i < shell_size; ++i)
        {
            checkInterruptAtStep(i);
            insertAfter(static_cast<UInt32>(i - 1), point_id[i]);
        }

        for (size_t ring = 1; ring < ring_ends.size(); ++ring)
        {
            checkInterrupt();
            const size_t begin = ringBegin(ring);
            const size_t size = ring_ends[ring] - begin;
            if (size < 2)
                continue;
            const size_t hole_size = size - 1;

            if (ring_touches[ring])
            {
                size_t touch = size;
                for (size_t i = 0; i < size; ++i)
                {
                    checkInterruptAtStep(i);
                    if (isJoined(point_id[begin + i]))
                    {
                        touch = i;
                        break;
                    }
                }
                if (touch != size)
                {
                    const size_t before = touch == 0 ? size - 2 : touch - 1;
                    const UInt32 position = findJoinPosition(point_id[begin + touch], points[begin + before]);
                    addJoinedHole(position, begin, hole_size, touch);
                    continue;
                }
            }

            /// The lowest of the leftmost vertices of the hole: the first one of them in the ring.
            size_t lowest = 0;
            for (size_t i = 1; i < hole_size; ++i)
            {
                checkInterruptAtStep(i);
                if (point_id[begin + i] < point_id[begin + lowest])
                    lowest = i;
            }

            const UInt32 join_vertex = findJoinableVertex(point_id[begin + lowest]);
            const UInt32 position = findJoinPosition(join_vertex, points[begin + lowest]);
            addJoinedHole(position, begin, hole_size, lowest);
        }

        ring_vertex.clear();
        UInt32 position = 0;
        do
        {
            checkInterrupt();
            ring_vertex.push_back(link_vertex[position]);
            position = link_next[position];
        } while (position != 0);
    }

    /// The direction from `origin` to `a` is the same as to `b`.
    static bool sameDirection(const Point & origin, const Point & a, const Point & b)
    {
        if (sideExact(origin, a, b) != 0)
            return false;
        const int ax = signOf(a.x - origin.x);
        const int ay = signOf(a.y - origin.y);
        if (ax == 0 && ay == 0)
            return false;
        return ax == signOf(b.x - origin.x) && ay == signOf(b.y - origin.y);
    }

    /// The ring passes through the apex of the corner once more: the ear is valid unless that pass goes
    /// through the inside of the corner, or along both of its sides backwards.
    [[nodiscard]] bool isValidEarAtRepeatedApex(UInt32 apex, const Point & p0, const Point & p1, const Point & p2) const
    {
        auto is_inside_corner = [&](const Point & point) { return sideExact(p1, p0, point) > 0 && sideExact(p1, point, p2) > 0; };

        for (UInt32 position = same[apex]; position != apex; position = same[position])
        {
            if (removed[position])
                continue;
            const Point & after = ring_point[next[position]];
            const Point & before = ring_point[previous[position]];
            if (is_inside_corner(after) || is_inside_corner(before))
                return false;
            if (sameDirection(p1, after, p0) && sameDirection(p1, before, p2))
                return false;
        }
        return true;
    }

    [[nodiscard]] bool isValidEar(UInt32 corner0, UInt32 apex, UInt32 corner2) const
    {
        const Point & p0 = ring_point[corner0];
        const Point & p1 = ring_point[apex];
        const Point & p2 = ring_point[corner2];
        const UInt32 vertex0 = ring_vertex[corner0];
        const UInt32 vertex1 = ring_vertex[apex];
        const UInt32 vertex2 = ring_vertex[corner2];

        Box box = boxOf(p0, p1);
        expandBox(box, Box(p2, p2));

        bool apex_is_repeated = false;
        const bool is_blocked = vertex_index.query(box, [&](size_t position)
        {
            if (position == apex || removed[position])
                return false;
            const Point & point = ring_point[position];
            if (!(point.x >= box.min_corner.x && point.x <= box.max_corner.x && point.y >= box.min_corner.y && point.y <= box.max_corner.y))
                return false;
            const UInt32 vertex = ring_vertex[position];
            if (vertex == vertex1)
            {
                apex_is_repeated = true;
                return false;
            }
            if (vertex == vertex0 || vertex == vertex2)
                return false;
            return triangleCovers(p0, p1, p2, point);
        });

        if (is_blocked)
            return false;
        if (!apex_is_repeated)
            return true;
        return isValidEarAtRepeatedApex(apex, p0, p1, p2);
    }

    /// Leaves one of the vertices of the joined ring that go one after another and are the same point.
    void removeRepeatedRingVertices()
    {
        size_t size = 0;
        for (size_t i = 0; i < ring_vertex.size(); ++i)
        {
            checkInterruptAtStep(i);
            const UInt32 vertex = ring_vertex[i];
            if (size == 0 || ring_vertex[size - 1] != vertex)
            {
                ring_vertex[size] = vertex;
                ++size;
            }
        }
        while (size > 1 && ring_vertex[size - 1] == ring_vertex[0])
            --size;
        ring_vertex.resize(size);
    }

    /// The joined ring as a list of corners, for the cutting of ears.
    void prepareRing()
    {
        const size_t count = ring_vertex.size();
        resizeWithInterrupt(ring_point, count);
        resizeWithInterrupt(next, count);
        resizeWithInterrupt(previous, count);
        resizeWithInterrupt(same, count);
        assignWithInterrupt(removed, count, UInt8(0));

        /// `vertex_position` is free now: the first position of every vertex, to link the positions of one vertex.
        assignWithInterrupt(vertex_position, unique_points.size(), none);
        for (size_t i = 0; i < count; ++i)
        {
            checkInterruptAtStep(i);
            const UInt32 vertex = ring_vertex[i];
            ring_point[i] = unique_points[vertex];
            next[i] = static_cast<UInt32>(i + 1 == count ? 0 : i + 1);
            previous[i] = static_cast<UInt32>(i == 0 ? count - 1 : i - 1);

            const UInt32 first = vertex_position[vertex];
            if (first == none)
            {
                vertex_position[vertex] = static_cast<UInt32>(i);
                same[i] = static_cast<UInt32>(i);
            }
            else
            {
                same[i] = same[first];
                same[first] = static_cast<UInt32>(i);
            }
        }

        vertex_index.build(count, true, [&](size_t i) { return Box(ring_point[i], ring_point[i]); });
        triangles.reserve(3 * (count - 2));
    }

    /// Cuts the ears of the joined ring one by one, going around it.
    ///
    /// After an ear is cut, the search goes on from the corner after the two that the cut has changed, as in JTS,
    /// so the triangles are the ones of PostGIS. In a long corridor the next ear is one of those two corners,
    /// and it is found only after a whole turn: the time is quadratic there.
    void clipEars()
    {
        const size_t count = ring_vertex.size();
        if (count < 3)
            return;

        prepareRing();

        size_t vertex_size = count;
        UInt32 corner0 = 0;
        UInt32 corner1 = 1;
        UInt32 corner2 = 2;

        auto remove_corner = [&]
        {
            const UInt32 after = next[corner1];
            next[corner0] = after;
            previous[after] = corner0;
            vertex_index.remove(corner1);
            removed[corner1] = 1;
            --vertex_size;
            corner1 = next[corner0];
            corner2 = next[corner1];
        };

        /// The number of corners that are not convex seen since the last ear: the limit is the one of JTS.
        size_t corner_scan_count = 0;
        /// The number of corners seen since the ring was changed: after a whole turn nothing can change anymore.
        /// JTS goes on: if the turn had a corner that is not convex, it reaches the limit above after more turns
        /// (so the message is the same here), otherwise it never ends.
        size_t unchanged_count = 0;
        size_t unchanged_not_convex_count = 0;

        while (true)
        {
            checkInterrupt();
            bool is_changed = false;
            const bool is_convex = sideExact(ring_point[corner0], ring_point[corner1], ring_point[corner2]) < 0;
            if (!is_convex)
            {
                ++unchanged_not_convex_count;
                /// A corner of repeated points is removed without a triangle.
                const UInt32 vertex0 = ring_vertex[corner0];
                const UInt32 vertex1 = ring_vertex[corner1];
                const UInt32 vertex2 = ring_vertex[corner2];
                if (vertex1 == vertex0 || vertex1 == vertex2 || vertex0 == vertex2)
                {
                    remove_corner();
                    is_changed = true;
                }
                ++corner_scan_count;
                if (corner_scan_count > 2 * vertex_size)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS, "Cannot triangulate a polygon that is not valid: unable to find a convex corner");
            }
            else if (isValidEar(corner0, corner1, corner2))
            {
                triangles.push_back(ring_vertex[corner0]);
                triangles.push_back(ring_vertex[corner1]);
                triangles.push_back(ring_vertex[corner2]);
                remove_corner();
                corner_scan_count = 0;
                is_changed = true;
            }

            if (vertex_size < 3)
                return;

            if (is_changed)
            {
                unchanged_count = 0;
                unchanged_not_convex_count = 0;
            }
            else
            {
                ++unchanged_count;
                if (unchanged_count >= vertex_size)
                {
                    if (unchanged_not_convex_count)
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS, "Cannot triangulate a polygon that is not valid: unable to find a convex corner");
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot triangulate a polygon that is not valid: unable to find a valid ear");
                }
            }

            corner0 = next[corner0];
            corner1 = next[corner0];
            corner2 = next[corner1];
        }
    }

    /// Cuts the ears in another order, for a caller that does not need the triangles of PostGIS: a corner is tested
    /// again only after one of its sides has changed. The corners wait in a queue, in the order of the ring at first,
    /// and a corner next to an ear that was cut goes to the end of the queue. So the ears are cut around the ring,
    /// as in `clipEars` (the triangles of a convex ring do not make a fan, whose long triangles are slow to test),
    /// but the corners that are known not to be ears are not visited again: the number of tests is linear.
    void clipEarsInAnyOrder()
    {
        const size_t count = ring_vertex.size();
        if (count < 3)
            return;

        prepareRing();

        /// The apexes of the corners to test, and the place of every apex in the queue: the other places of it are obsolete.
        resizeWithInterrupt(ear_queue, count);
        forEachIndexWithInterrupt(0, count, [&](size_t i) { ear_queue[i] = static_cast<UInt32>(i); });
        resizeWithInterrupt(queue_place, count);
        forEachIndexWithInterrupt(0, count, [&](size_t i) { queue_place[i] = static_cast<UInt32>(i); });

        auto enqueue = [&](UInt32 apex)
        {
            queue_place[apex] = static_cast<UInt32>(ear_queue.size());
            ear_queue.push_back(apex);
        };

        size_t vertex_size = count;
        size_t head = 0;
        /// Whether a corner was removed, and a corner that is not convex was seen, since all corners were put into the queue.
        bool is_changed = true;
        bool has_not_convex = false;

        while (vertex_size >= 3)
        {
            checkInterrupt();
            if (head == ear_queue.size())
            {
                /// A corner can become an ear without a change of its sides only in a ring that touches itself.
                /// Then all corners are tested anew, and if that changes nothing, nothing can change anymore.
                if (!is_changed)
                {
                    if (has_not_convex)
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS, "Cannot triangulate a polygon that is not valid: unable to find a convex corner");
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS, "Cannot triangulate a polygon that is not valid: unable to find a valid ear");
                }
                is_changed = false;
                has_not_convex = false;
                ear_queue.clear();
                head = 0;
                for (size_t i = 0; i < count; ++i)
                {
                    checkInterruptAtStep(i);
                    if (!removed[i])
                        enqueue(static_cast<UInt32>(i));
                }
            }

            const size_t place = head;
            ++head;
            const UInt32 apex = ear_queue[place];
            if (removed[apex] || queue_place[apex] != place)
                continue;

            const UInt32 corner0 = previous[apex];
            const UInt32 corner2 = next[apex];
            bool is_removed = false;
            if (sideExact(ring_point[corner0], ring_point[apex], ring_point[corner2]) >= 0)
            {
                has_not_convex = true;
                /// A corner of repeated points is removed without a triangle.
                const UInt32 vertex0 = ring_vertex[corner0];
                const UInt32 vertex1 = ring_vertex[apex];
                const UInt32 vertex2 = ring_vertex[corner2];
                is_removed = vertex1 == vertex0 || vertex1 == vertex2 || vertex0 == vertex2;
            }
            else if (isValidEar(corner0, apex, corner2))
            {
                triangles.push_back(ring_vertex[corner0]);
                triangles.push_back(ring_vertex[apex]);
                triangles.push_back(ring_vertex[corner2]);
                is_removed = true;
            }

            if (is_removed)
            {
                next[corner0] = corner2;
                previous[corner2] = corner0;
                vertex_index.remove(apex);
                removed[apex] = 1;
                --vertex_size;
                is_changed = true;
                enqueue(corner0);
                enqueue(corner2);
            }
        }
    }

    static UInt64 edgeKey(UInt32 a, UInt32 b)
    {
        return a < b ? (UInt64(a) << 32) | b : (UInt64(b) << 32) | a;
    }

    /// The first slot of a key in a table of 2^(64 - shift) slots: the multiplicative hash, which wraps around.
    NO_SANITIZE_UNSIGNED_OVERFLOW static size_t edgeSlot(UInt64 key, int shift)
    {
        return static_cast<size_t>((key * 0x9E3779B97F4A7C15ULL) >> shift);
    }

    /// Connects the triangles that have an edge in common. An edge is known by its two vertices.
    void buildNeighbors()
    {
        const size_t triangle_count = triangles.size() / 3;
        assignWithInterrupt(neighbors, triangles.size(), none);

        size_t capacity = 16;
        while (capacity < triangles.size() * 2)
            capacity *= 2;
        constexpr UInt64 empty_key = std::numeric_limits<UInt64>::max();
        /// The table of a polygon of millions of vertices is gigabytes.
        assignWithInterrupt(edge_keys, capacity, empty_key);
        resizeWithInterrupt(edge_triangles, capacity);
        const size_t mask = capacity - 1;
        const int shift = 64 - std::bit_width(mask);

        for (size_t triangle = 0; triangle < triangle_count; ++triangle)
        {
            /// Three lookups in a hash table that does not fit into the cache.
            checkInterrupt();
            for (size_t edge = 0; edge < 3; ++edge)
            {
                const UInt32 from = triangles[3 * triangle + edge];
                const UInt32 to = triangles[3 * triangle + (edge + 1) % 3];
                const UInt64 key = edgeKey(from, to);

                size_t slot = edgeSlot(key, shift);
                while (edge_keys[slot] != empty_key && edge_keys[slot] != key)
                    slot = (slot + 1) & mask;

                if (edge_keys[slot] == empty_key)
                {
                    edge_keys[slot] = key;
                    edge_triangles[slot] = static_cast<UInt32>(triangle);
                    continue;
                }

                /// The first triangle with this edge is the neighbour; on its side the edge starts at the vertex `to`.
                const UInt32 other = edge_triangles[slot];
                neighbors[3 * triangle + edge] = other;
                for (size_t other_edge = 0; other_edge < 3; ++other_edge)
                {
                    if (triangles[3 * other + other_edge] == to)
                    {
                        neighbors[3 * other + other_edge] = static_cast<UInt32>(triangle);
                        break;
                    }
                }
            }
        }
    }

    /// The index of the edge of the triangle that has `neighbor` on the other side.
    [[nodiscard]] size_t edgeTo(UInt32 triangle, UInt32 neighbor) const
    {
        for (size_t edge = 0; edge < 3; ++edge)
            if (neighbors[3 * triangle + edge] == neighbor)
                return edge;
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot triangulate a polygon that is not valid: its triangles overlap");
    }

    void replaceNeighbor(UInt32 triangle, UInt32 old_neighbor, UInt32 new_neighbor)
    {
        for (size_t edge = 0; edge < 3; ++edge)
        {
            if (neighbors[3 * triangle + edge] == old_neighbor)
            {
                neighbors[3 * triangle + edge] = new_neighbor;
                return;
            }
        }
    }

    /// Flips the edge between two triangles if they make a convex quadrilateral and are not a Delaunay pair.
    bool improveEdge(UInt32 triangle, size_t edge)
    {
        const UInt32 other = neighbors[3 * triangle + edge];
        const size_t other_edge = edgeTo(other, triangle);

        const UInt32 adjacent0 = triangles[3 * triangle + edge];
        const UInt32 adjacent1 = triangles[3 * triangle + (edge + 1) % 3];
        const UInt32 opposite0 = triangles[3 * triangle + (edge + 2) % 3];
        const UInt32 opposite1 = triangles[3 * other + (other_edge + 2) % 3];

        const Point & adj0 = unique_points[adjacent0];
        const Point & adj1 = unique_points[adjacent1];
        const Point & opp0 = unique_points[opposite0];
        const Point & opp1 = unique_points[opposite1];

        if (sideExact(opp0, adj0, opp1) != sideExact(opp1, adj1, opp0))
            return false;

        /// PostGIS flips an edge only when a vertex is clearly inside the circle of the other triangle. In experiments
        /// it never flipped four points that are on one circle (a rectangle, a regular grid), never flipped against
        /// the exact sign of the in-circle determinant, and mostly kept the edge when the vertex was inside by less
        /// than about ten rounding errors of the determinant. The exact sign flips all of the latter, and so it
        /// agrees with PostGIS less often in polygons whose vertices are on a grid or on a circle. So the test is
        /// "inside for certain": it cannot flip an edge back and forth, and it needs no exact arithmetic for the many
        /// rectangles of a grid. Four points that are nearly on one circle keep the diagonal of the ear clipping.
        if (!Detail::inCircleCertain(adj0, opp0, adj1, opp1) && !Detail::inCircleCertain(adj1, opp1, adj0, opp0))
            return false;

        const UInt32 neighbor0 = neighbors[3 * triangle + (edge + 2) % 3];
        const UInt32 neighbor1 = neighbors[3 * triangle + (edge + 1) % 3];
        const UInt32 neighbor2 = neighbors[3 * other + (other_edge + 1) % 3];
        const UInt32 neighbor3 = neighbors[3 * other + (other_edge + 2) % 3];

        triangles[3 * triangle] = opposite1;
        triangles[3 * triangle + 1] = opposite0;
        triangles[3 * triangle + 2] = adjacent0;
        triangles[3 * other] = opposite0;
        triangles[3 * other + 1] = opposite1;
        triangles[3 * other + 2] = adjacent1;

        neighbors[3 * triangle] = other;
        neighbors[3 * triangle + 1] = neighbor0;
        neighbors[3 * triangle + 2] = neighbor2;
        if (neighbor2 != none)
            replaceNeighbor(neighbor2, other, triangle);

        neighbors[3 * other] = triangle;
        neighbors[3 * other + 1] = neighbor3;
        neighbors[3 * other + 2] = neighbor1;
        if (neighbor1 != none)
            replaceNeighbor(neighbor1, triangle, other);

        return true;
    }

    /// Flips edges, pass after pass over the triangles, until a pass flips nothing.
    void improve()
    {
        constexpr size_t max_passes = 200;
        const size_t triangle_count = triangles.size() / 3;

        /// The pass in which a triangle was changed, and the pass in which an edge was found good: an edge is not tested
        /// again while both its triangles are the same as they were then. The flips are the same as without that.
        assignWithInterrupt(triangle_changed, triangle_count, UInt8(0));
        assignWithInterrupt(edge_tested, triangles.size(), UInt8(0));

        for (size_t pass = 1; pass <= max_passes; ++pass)
        {
            size_t flips = 0;
            for (size_t triangle = 0; triangle + 1 < triangle_count; ++triangle)
            {
                checkInterrupt();
                for (size_t edge = 0; edge < 3; ++edge)
                {
                    const UInt32 other = neighbors[3 * triangle + edge];
                    if (other == none)
                        continue;
                    const UInt8 tested = edge_tested[3 * triangle + edge];
                    if (tested > triangle_changed[triangle] && tested > triangle_changed[other])
                        continue;

                    if (improveEdge(static_cast<UInt32>(triangle), edge))
                    {
                        ++flips;
                        triangle_changed[triangle] = static_cast<UInt8>(pass);
                        triangle_changed[other] = static_cast<UInt8>(pass);
                    }
                    else
                        edge_tested[3 * triangle + edge] = static_cast<UInt8>(pass);
                }
            }
            if (flips == 0)
                return;
        }
    }
};

/// Calls `f(rings)` for every polygon of an areal geometry.
template <typename F>
void forEachPolygon(const GeometryView & geometry, F && f)
{
    if (geometry.dimension != Dimension::Areal)
        return;
    const auto & parts = geometry.parts;
    size_t begin = 0;
    while (begin < parts.size())
    {
        checkInterrupt();
        size_t end = begin + 1;
        while (end < parts.size() && !parts[end].starts_polygon)
            ++end;
        checkInterruptAfterPass(end - begin);
        f(parts.subspan(begin, end - begin));
        begin = end;
    }
}

void triangulate(
    const GeometryView & geometry, bool is_any, Vector<Point> & vertices, Vector<UInt32> & indexes, Vector<UInt32> * neighbors)
{
    vertices.clear();
    indexes.clear();
    if (neighbors)
        neighbors->clear();

    /// The test of a point against the circle of a triangle multiplies four differences of coordinates: coordinates
    /// of extreme magnitudes are moved to the usual ones and back (`TopologyScaling.h`).
    if (const int shift = TopologyDetail::extremeShift(TopologyDetail::magnitudeOf(geometry), TopologyDetail::usual_exponent_of_four);
        shift != 0) [[unlikely]]
    {
        const TopologyDetail::ShiftedGeometry shifted(geometry, shift);
        triangulate(shifted.view, is_any, vertices, indexes, neighbors);
        TopologyDetail::shiftPoints(vertices, -shift);
        return;
    }

    PolygonTriangulator triangulator;
    forEachPolygon(
        geometry, [&](std::span<const Part> rings) { triangulator.triangulate(rings, is_any, vertices, indexes, neighbors); });
}

}

void triangulatePolygon(const GeometryView & geometry, Vector<Point> & vertices, Vector<UInt32> & triangle_vertex_indexes)
{
    triangulate(geometry, false, vertices, triangle_vertex_indexes, nullptr);
}

void triangulatePolygonAny(const GeometryView & geometry, Vector<Point> & vertices, Vector<UInt32> & triangle_vertex_indexes)
{
    triangulate(geometry, true, vertices, triangle_vertex_indexes, nullptr);
}

void triangulatePolygon(
    const GeometryView & geometry, Vector<Point> & vertices, Vector<UInt32> & triangle_vertex_indexes, Vector<UInt32> & triangle_neighbors)
{
    triangulate(geometry, false, vertices, triangle_vertex_indexes, &triangle_neighbors);
}

void triangulatePolygon(const GeometryView & geometry, Geometry & result)
{
    result.clear(GeometryType::MultiPolygon);

    Vector<Point> vertices;
    Vector<UInt32> indexes;
    triangulate(geometry, false, vertices, indexes, nullptr);

    result.points.reserve(indexes.size() / 3 * 4);
    for (size_t i = 0; i + 2 < indexes.size(); i += 3)
    {
        checkInterruptAtStep(i / 3);
        result.add(vertices[indexes[i]]);
        result.add(vertices[indexes[i + 1]]);
        result.add(vertices[indexes[i + 2]]);
        result.add(vertices[indexes[i]]);
        result.endPart();
        result.endPolygon();
    }
}

}

}
