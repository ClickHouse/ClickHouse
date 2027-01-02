#include <Common/Geometry/BufferPolygons.h>

#include <Common/Geometry/BufferSort.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/NodingIntersection.h>

#include <base/defines.h>

#include <algorithm>
#include <cstring>
#include <limits>

namespace DB::Geo::BufferDetail
{

using TopologyDetail::none;
using TopologyDetail::TopologyGraph;

namespace
{

constexpr Int32 depth_unset = std::numeric_limits<Int32>::min();

/// The segments of the edges are indexed in groups of this many for the rays.
constexpr size_t segments_per_chunk = 8;

/// How many points of a hole that are vertices of a shell are looked through for one that is not.
constexpr size_t max_common_vertices_to_skip = 16;

void extend(Box & box, const Point & point)
{
    box.min_corner.x = std::min(box.min_corner.x, point.x);
    box.min_corner.y = std::min(box.min_corner.y, point.y);
    box.max_corner.x = std::max(box.max_corner.x, point.x);
    box.max_corner.y = std::max(box.max_corner.y, point.y);
}

Box boxOf(PointsView points)
{
    Box box(points[0], points[0]);
    forEachWithInterrupt(points, [&](const Point & point) { extend(box, point); });
    return box;
}

bool boxContains(const Box & outer, const Box & inner)
{
    return inner.min_corner.x >= outer.min_corner.x && inner.max_corner.x <= outer.max_corner.x
        && inner.min_corner.y >= outer.min_corner.y && inner.max_corner.y <= outer.max_corner.y;
}

bool boxEquals(const Box & a, const Box & b)
{
    return a.min_corner == b.min_corner && a.max_corner == b.max_corner;
}

bool lessPoint(const Point & a, const Point & b)
{
    return a.x != b.x ? a.x < b.x : a.y < b.y;
}

/// The direction in which a line is read to compare it with other lines whatever way they are written:
/// from the end whose points are less (`CoordinateArrays.increasingDirection` of JTS).
bool isReadForward(PointsView line)
{
    const size_t size = line.size();
    for (size_t i = 0; i < size / 2; ++i)
    {
        checkInterruptAtStep(i);
        const Point & front = line[i];
        const Point & back = line[size - 1 - i];
        if (!(front == back))
            return lessPoint(front, back);
    }
    return true;
}

/// The lines are of one size.
bool equalAsRead(PointsView a, bool a_forward, PointsView b, bool b_forward)
{
    const size_t size = a.size();
    for (size_t i = 0; i < size; ++i)
    {
        checkInterruptAtStep(i);
        const Point & point_a = a_forward ? a[i] : a[size - 1 - i];
        const Point & point_b = b_forward ? b[i] : b[size - 1 - i];
        if (!(point_a == point_b))
            return false;
    }
    return true;
}

/// The multiplication wraps around, as a hash does.
NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 mixHash(UInt64 hash, Float64 value)
{
    UInt64 bits = 0;
    memcpy(&bits, &value, sizeof(bits));
    hash ^= bits;
    hash *= 0xFF51AFD7ED558CCDULL;
    hash ^= hash >> 33;
    return hash;
}

/// `SubgraphDepthLocater.DepthSegment` of JTS: the order of the segments that a horizontal line meets, from the left
/// to the right.
int comparePointInExtent(const Point & point, const Point & low, const Point & high)
{
    if (point.y >= low.y && point.y <= high.y)
        return -NodingDetail::orientation(low, high, point);
    return 0;
}

template <typename Segment>
int compareDepthSegments(const Segment & a, const Segment & b)
{
    if (std::min(a.low.x, a.high.x) > std::max(b.low.x, b.high.x))
        return 1;
    if (std::max(a.low.x, a.high.x) < std::min(b.low.x, b.high.x))
        return -1;
    if (a.low.y > b.high.y)
        return 1;
    if (a.high.y < b.low.y)
        return -1;

    /// An end of one segment that is in the range of the other one is on one of its sides.
    if (const int order = comparePointInExtent(a.low, b.low, b.high); order != 0)
        return order;
    if (const int order = comparePointInExtent(a.high, b.low, b.high); order != 0)
        return order;
    if (const int order = -comparePointInExtent(b.low, a.low, a.high); order != 0)
        return order;
    if (const int order = -comparePointInExtent(b.high, a.low, a.high); order != 0)
        return order;

    /// The segments touch in a point and go apart from it.
    if (a.high.y > b.high.y)
        return 1;
    if (a.high.y < b.high.y)
        return -1;
    return 0;
}

}

void PolygonAssembler::mergeEdges(const SegmentStrings & noded)
{
    edges.clear();
    depth_delta.clear();

    size_t table_size = 16;
    while (table_size < 2 * noded.size())
        table_size *= 2;
    assignWithInterrupt(merge_table, table_size, none);
    const size_t mask = table_size - 1;

    for (size_t i = 0; i < noded.size(); ++i)
    {
        const PointsView line = noded.string(i);
        checkInterrupt(line.size());

        /// A piece without a length tells nothing.
        if (line.size() < 2 || (line.size() == 2 && line[0] == line[1]))
            continue;

        /// Along a curve that has the buffer on its right the depth on the left is less by one.
        const Int32 delta = noded.tags[i] == tag_buffer_on_right ? -1 : 1;

        const bool is_forward = isReadForward(line);
        const Point & first = is_forward ? line.front() : line.back();
        const Point & second = is_forward ? line[1] : line[line.size() - 2];
        UInt64 hash = line.size();
        hash = mixHash(hash, first.x);
        hash = mixHash(hash, first.y);
        hash = mixHash(hash, second.x);
        hash = mixHash(hash, second.y);

        size_t slot = hash & mask;
        UInt32 found = none;
        bool found_forward = true;
        for (; merge_table[slot] != none; slot = (slot + 1) & mask)
        {
            checkInterrupt();
            const PointsView other = edges.string(merge_table[slot]);
            if (other.size() != line.size())
                continue;
            const bool other_forward = isReadForward(other);
            if (equalAsRead(line, is_forward, other, other_forward))
            {
                found = merge_table[slot];
                found_forward = other_forward;
                break;
            }
        }

        if (found == none)
        {
            merge_table[slot] = static_cast<UInt32>(edges.size());
            appendWithInterrupt(edges.points, line.data(), line.data() + line.size());
            edges.ends.push_back(edges.points.size());
            edges.tags.push_back(0);
            depth_delta.push_back(delta);
        }
        else
            depth_delta[found] += is_forward == found_forward ? delta : -delta;
    }
}

void PolygonAssembler::findSubgraphs()
{
    /// The walk of `BufferSubgraph` of JTS: a stack of nodes; a node is visited when it is taken from the stack,
    /// its edges are listed counterclockwise and the nodes at their other ends are put on the stack.
    const size_t node_count = graph.node_first.size();
    assignWithInterrupt(visited, node_count, 0);
    walk_edges.clear();
    subgraphs.clear();
    edge_walk_position.resize(graph.edgeCount());
    checkInterruptAfterPass(node_count + graph.edgeCount());
    for (size_t start = 0; start < node_count; ++start)
    {
        checkInterruptAtStep(start);
        if (visited[start])
            continue;

        Subgraph subgraph;
        subgraph.begin = static_cast<UInt32>(walk_edges.size());
        bool has_point = false;

        stack.clear();
        stack.push_back(static_cast<UInt32>(start));
        while (!stack.empty())
        {
            const UInt32 node = stack.back();
            stack.pop_back();
            /// A node can be on the stack several times; the later times change nothing, because by then all its
            /// neighbours are visited.
            if (visited[node])
                continue;
            visited[node] = 1;
            checkInterrupt();

            const UInt32 first = graph.node_first[node];
            UInt32 half_edge = first;
            do
            {
                checkInterrupt();
                if (TopologyGraph::isForward(half_edge))
                {
                    edge_walk_position[half_edge >> 1] = static_cast<UInt32>(walk_edges.size());
                    const PointsView points = graph.edgePoints(half_edge >> 1);
                    if (!has_point)
                        subgraph.box = Box(points[0], points[0]);
                    /// The rightmost point of the part is looked for among the points of the edges except their last ones,
                    /// as in JTS (`RightmostEdgeFinder`), and is the first of them in this order.
                    for (size_t i = 0; i + 1 < points.size(); ++i)
                    {
                        checkInterruptAtStep(i);
                        if (!has_point || points[i].x > subgraph.rightmost)
                        {
                            has_point = true;
                            subgraph.rightmost = points[i].x;
                            subgraph.rightmost_half_edge = half_edge;
                            subgraph.rightmost_index = static_cast<UInt32>(i);
                        }
                    }
                    forEachWithInterrupt(points, [&](const Point & point) { extend(subgraph.box, point); });
                }
                walk_edges.push_back(half_edge);
                const UInt32 neighbour = graph.node_of[TopologyGraph::sym(half_edge)];
                if (!visited[neighbour])
                    stack.push_back(neighbour);
                half_edge = graph.origin_next[half_edge];
            } while (half_edge != first);
        }

        subgraph.end = static_cast<UInt32>(walk_edges.size());
        subgraphs.push_back(subgraph);
    }
}

void PolygonAssembler::buildChunkTree()
{
    chunk_boxes.clear();
    chunk_edge.clear();
    chunk_segment.clear();
    max_x = -std::numeric_limits<Float64>::infinity();
    const size_t edge_count = graph.edgeCount();
    for (size_t edge = 0; edge < edge_count; ++edge)
    {
        const PointsView points = graph.edgePoints(edge);
        checkInterrupt(points.size());
        for (size_t begin = 0; begin + 1 < points.size(); begin += segments_per_chunk)
        {
            checkInterruptAtStep(begin / segments_per_chunk);
            const size_t end = std::min(points.size(), begin + segments_per_chunk + 1);
            const Box box = boxOf(points.subspan(begin, end - begin));
            max_x = std::max(max_x, box.max_corner.x);
            chunk_boxes.push_back(box);
            chunk_edge.push_back(static_cast<UInt32>(edge));
            chunk_segment.push_back(static_cast<UInt32>(begin));
        }
    }
    chunk_tree.build(chunk_boxes);
    has_chunk_tree = true;
}

Int32 PolygonAssembler::outsideDepth(UInt32 rank, const Point & point)
{
    /// `SubgraphDepthLocater` of JTS: the depth on the left of the first segment of the parts built before that
    /// the ray from the point to the right meets. Only a part whose box has the point can have the point inside,
    /// and usually there is none.
    bool is_in_box = false;
    subgraph_tree.query(Box(point, point), [&](UInt32 id)
    {
        if (subgraph_rank[id] >= rank)
            return false;
        is_in_box = true;
        return true;
    });
    if (!is_in_box)
        return 0;

    if (!has_chunk_tree)
        buildChunkTree();

    stabbed.clear();
    chunk_tree.query(Box(point, Point(std::max(max_x, point.x), point.y)), [&](UInt32 chunk)
    {
        /// The ray of every part can meet a large part of the segments of the parts before it.
        checkInterrupt(segments_per_chunk);
        const UInt32 edge = chunk_edge[chunk];
        if (edge_rank[edge] >= rank)
            return;
        const PointsView points = graph.edgePoints(edge);
        const size_t begin = chunk_segment[chunk];
        const size_t end = std::min(points.size() - 1, begin + segments_per_chunk);
        for (size_t i = begin; i < end; ++i)
        {
            const bool is_upward = points[i].y <= points[i + 1].y;
            const Point & low = is_upward ? points[i] : points[i + 1];
            const Point & high = is_upward ? points[i + 1] : points[i];
            if (std::max(low.x, high.x) < point.x)
                continue;
            /// A horizontal segment has a neighbour with the same depths.
            if (low.y == high.y)
                continue;
            if (point.y < low.y || point.y > high.y)
                continue;
            /// The point is on the right of the segment.
            if (NodingDetail::orientation(low, high, point) < 0)
                continue;

            DepthSegment segment;
            segment.low = low;
            segment.high = high;
            /// The left of the segment directed upwards is the left of the edge, or its right if the edge goes downwards.
            segment.left_depth = is_upward ? depth_right[2 * edge + 1] : depth_right[2 * edge];
            segment.rank = edge_rank[edge];
            segment.walk_position = edge_walk_position[edge];
            segment.segment = static_cast<UInt32>(i);
            stabbed.push_back(segment);
        }
    });
    if (stabbed.empty())
        return 0;

    /// In the order in which JTS lists them: of two segments that the comparison does not tell apart the first is taken.
    /// No two elements are equivalent for the sort: a segment of an edge is listed once.
    interruptibleSort(stabbed.begin(), stabbed.end(), [](const DepthSegment & a, const DepthSegment & b)
    {
        if (a.rank != b.rank)
            return a.rank < b.rank;
        if (a.walk_position != b.walk_position)
            return a.walk_position < b.walk_position;
        return a.segment < b.segment;
    });
    size_t leftmost = 0;
    for (size_t i = 1; i < stabbed.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (compareDepthSegments(stabbed[i], stabbed[leftmost]) < 0)
            leftmost = i;
    }
    return stabbed[leftmost].left_depth;
}

bool PolygonAssembler::setDepths(UInt32 half_edge, Int32 right)
{
    const Int32 delta = depth_delta[half_edge >> 1];
    const Int32 left = right + (TopologyGraph::isForward(half_edge) ? delta : -delta);
    const UInt32 reverse = TopologyGraph::sym(half_edge);
    if (depth_right[half_edge] != depth_unset && depth_right[half_edge] != right)
        return false;
    if (depth_right[reverse] != depth_unset && depth_right[reverse] != left)
        return false;
    depth_right[half_edge] = right;
    depth_right[reverse] = left;
    return true;
}

bool PolygonAssembler::computeDepths(const Subgraph & subgraph, Int32 outside_depth)
{
    /// A half-edge at the rightmost point that has the outside of the part on its right.
    UInt32 start = subgraph.rightmost_half_edge;
    if (subgraph.rightmost_index == 0)
    {
        /// The point is a node. Nothing goes from it to the right (except an edge that the curves pass as many
        /// times one way as the other, which changes no depth), so the first edge counterclockwise from
        /// the direction of the axis `x` has the outside before it.
        start = graph.node_first[graph.node_of[start]];
    }
    else
    {
        const PointsView points = graph.edgePoints(start >> 1);
        const Point & previous = points[subgraph.rightmost_index - 1];
        const Point & vertex = points[subgraph.rightmost_index];
        const Point & next = points[subgraph.rightmost_index + 1];
        const int turn = NodingDetail::orientation(previous, vertex, next);
        const bool is_outside_on_right = turn > 0 || (turn == 0 && next.y > previous.y);
        if (!is_outside_on_right)
            start = TopologyGraph::sym(start);
    }
    if (!setDepths(start, outside_depth))
        return false;

    /// From a node whose edge has its depths, around the node: the right of the next edge counterclockwise is
    /// the left of the edge before it. An edge gets the same depths from both its ends, or the graph is not planar.
    stack.clear();
    const UInt32 start_node = graph.node_of[start];
    depth_visited[start_node] = 1;
    stack.push_back(start_node);
    while (!stack.empty())
    {
        const UInt32 node = stack.back();
        stack.pop_back();
        checkInterrupt();

        const UInt32 first = graph.node_first[node];
        UInt32 known = none;
        UInt32 half_edge = first;
        do
        {
            checkInterrupt();
            if (depth_right[half_edge] != depth_unset)
            {
                known = half_edge;
                break;
            }
            half_edge = graph.origin_next[half_edge];
        } while (half_edge != first);
        if (known == none)
            return false;

        Int32 depth = depth_right[TopologyGraph::sym(known)];
        for (half_edge = graph.origin_next[known]; half_edge != known; half_edge = graph.origin_next[half_edge])
        {
            checkInterrupt();
            if (!setDepths(half_edge, depth))
                return false;
            depth = depth_right[TopologyGraph::sym(half_edge)];
        }
        if (depth != depth_right[known])
            return false;

        half_edge = first;
        do
        {
            checkInterrupt();
            const UInt32 neighbour = graph.node_of[TopologyGraph::sym(half_edge)];
            if (!depth_visited[neighbour])
            {
                depth_visited[neighbour] = 1;
                stack.push_back(neighbour);
            }
            half_edge = graph.origin_next[half_edge];
        } while (half_edge != first);
    }
    return true;
}

void PolygonAssembler::linkResultEdges()
{
    /// Around a node counterclockwise, an edge of the result that comes in is followed by the next edge of the result
    /// that goes out (`DirectedEdgeStar.linkResultDirectedEdges` of JTS).
    const size_t node_count = graph.node_first.size();
    for (size_t node = 0; node < node_count; ++node)
    {
        checkInterrupt();
        const UInt32 first = graph.node_first[node];
        UInt32 first_out = none;
        UInt32 incoming = none;
        bool is_linking = false;
        UInt32 out = first;
        do
        {
            checkInterrupt();
            const UInt32 in = TopologyGraph::sym(out);
            const bool is_out_result = is_result[out];
            const bool is_in_result = is_result[in];
            if (is_out_result || is_in_result)
            {
                if (first_out == none && is_out_result)
                    first_out = out;
                if (!is_linking)
                {
                    if (is_in_result)
                    {
                        incoming = in;
                        is_linking = true;
                    }
                }
                else if (is_out_result)
                {
                    next_max[incoming] = out;
                    is_linking = false;
                }
            }
            out = graph.origin_next[out];
        } while (out != first);

        /// If there is no edge that goes out, the edge that comes in stays without the next one, and the ring
        /// that it is in fails.
        if (is_linking && first_out != none)
            next_max[incoming] = first_out;
    }
}

template <typename Next>
bool PolygonAssembler::addRing(UInt32 start, Next && next, UInt32 & ring)
{
    const size_t begin = ring_points.size();
    UInt32 half_edge = start;
    bool is_first = true;
    do
    {
        if (half_edge == none)
            return false;
        const PointsView points = graph.edgePoints(half_edge >> 1);
        checkInterrupt(points.size());
        if (TopologyGraph::isForward(half_edge))
        {
            for (size_t i = is_first ? 0 : 1; i < points.size(); ++i)
            {
                checkInterruptAtStep(i);
                ring_points.push_back(points[i]);
            }
        }
        else
        {
            for (size_t i = points.size() - (is_first ? 0 : 1); i > 0; --i)
            {
                checkInterruptAtStep(i);
                ring_points.push_back(points[i - 1]);
            }
        }
        is_first = false;
        if (!next(half_edge))
            return false;
    } while (half_edge != start);

    /// A ring of less than three different points is not a ring.
    if (ring_points.size() - begin < 4 || !(ring_points[begin] == ring_points.back()))
        return false;

    ring = static_cast<UInt32>(ring_ends.size());
    ring_ends.push_back(static_cast<UInt32>(ring_points.size()));
    const PointsView view = ringPoints(ring);
    ring_is_hole.push_back(TopologyDetail::isCounterClockwise(view));
    ring_boxes.push_back(boxOf(view));
    hole_first.push_back(none);
    hole_last.push_back(none);
    hole_next.push_back(none);
    return true;
}

void PolygonAssembler::addHole(UInt32 shell, UInt32 hole)
{
    if (hole_first[shell] == none)
        hole_first[shell] = hole;
    else
        hole_next[hole_last[shell]] = hole;
    hole_last[shell] = hole;
}

bool PolygonAssembler::linkMinimalEdges(UInt32 node, UInt32 ring)
{
    /// Around the node clockwise, an edge of the ring that comes in is followed by the next edge of the ring that goes out
    /// (`DirectedEdgeStar.linkMinimalDirectedEdges` of JTS): the ring is cut at the node.
    star.clear();
    const UInt32 first = graph.node_first[node];
    UInt32 half_edge = first;
    do
    {
        checkInterrupt();
        if (is_result[half_edge] || is_result[TopologyGraph::sym(half_edge)])
            star.push_back(half_edge);
        half_edge = graph.origin_next[half_edge];
    } while (half_edge != first);

    UInt32 first_out = none;
    UInt32 incoming = none;
    bool is_linking = false;
    for (size_t i = star.size(); i > 0; --i)
    {
        checkInterruptAtStep(i);
        const UInt32 out = star[i - 1];
        const UInt32 in = TopologyGraph::sym(out);
        if (first_out == none && max_ring_of[out] == ring)
            first_out = out;
        if (!is_linking)
        {
            if (max_ring_of[in] != ring)
                continue;
            incoming = in;
            is_linking = true;
        }
        else
        {
            if (max_ring_of[out] != ring)
                continue;
            next_min[incoming] = out;
            is_linking = false;
        }
    }
    if (is_linking)
    {
        if (first_out == none)
            return false;
        next_min[incoming] = first_out;
    }
    return true;
}

bool PolygonAssembler::buildSubgraph(const Subgraph & subgraph)
{
    checkInterrupt(subgraph.end - subgraph.begin);
    simple_rings.clear();
    const size_t free_holes_before = free_holes.size();

    for (size_t position = subgraph.begin; position < subgraph.end; ++position)
    {
        checkInterruptAtStep(position - subgraph.begin);
        const UInt32 start = walk_edges[position];
        if (!is_result[start] || max_ring_of[start] != none)
            continue;

        /// The maximal ring that starts with this edge.
        const UInt32 max_ring = max_ring_count;
        ++max_ring_count;
        bool touches_itself = false;
        max_ring_edges.clear();
        UInt32 half_edge = start;
        do
        {
            if (half_edge == none || max_ring_of[half_edge] != none)
                return false;
            checkInterrupt();
            max_ring_of[half_edge] = max_ring;
            max_ring_edges.push_back(half_edge);
            const UInt32 node = graph.node_of[half_edge];
            if (node_ring[node] == max_ring)
            {
                ++node_out_count[node];
                touches_itself = true;
            }
            else
            {
                node_ring[node] = max_ring;
                node_out_count[node] = 1;
            }
            half_edge = next_max[half_edge];
        } while (half_edge != start);

        if (!touches_itself)
        {
            size_t index = 0;
            UInt32 ring = none;
            const bool ok = addRing(
                start,
                [&](UInt32 & current)
                {
                    ++index;
                    current = index < max_ring_edges.size() ? max_ring_edges[index] : start;
                    return true;
                },
                ring);
            if (!ok)
                return false;
            simple_rings.push_back(ring);
            continue;
        }

        /// The ring passes through a node more than once: it is cut there into minimal rings, of which at most one
        /// is an exterior ring, and the other ones are its holes.
        for (size_t i = 0; i < max_ring_edges.size(); ++i)
        {
            checkInterruptAtStep(i);
            const UInt32 current = max_ring_edges[i];
            const UInt32 previous = max_ring_edges[i == 0 ? max_ring_edges.size() - 1 : i - 1];
            const UInt32 node = graph.node_of[current];
            if (node_out_count[node] == 1)
                next_min[previous] = current;
            else if (node_linked_ring[node] != max_ring)
            {
                node_linked_ring[node] = max_ring;
                if (!linkMinimalEdges(node, max_ring))
                    return false;
            }
        }

        min_rings.clear();
        for (const UInt32 first : max_ring_edges)
        {
            checkInterrupt();
            if (min_ring_of[first] != none)
                continue;
            const UInt32 min_ring = min_ring_count;
            ++min_ring_count;
            UInt32 ring = none;
            const bool ok = addRing(
                first,
                [&](UInt32 & current)
                {
                    if (min_ring_of[current] != none)
                        return false;
                    min_ring_of[current] = min_ring;
                    current = next_min[current];
                    return true;
                },
                ring);
            if (!ok)
                return false;
            min_rings.push_back(ring);
        }

        UInt32 shell = none;
        size_t shell_count = 0;
        for (const UInt32 ring : min_rings)
        {
            checkInterrupt();
            if (!ring_is_hole[ring])
            {
                shell = ring;
                ++shell_count;
            }
        }
        if (shell_count > 1)
            return false;

        if (shell != none)
        {
            for (const UInt32 ring : min_rings)
            {
                checkInterrupt();
                if (ring_is_hole[ring])
                    addHole(shell, ring);
            }
            shells.push_back(shell);
        }
        else
        {
            for (const UInt32 ring : min_rings)
            {
                checkInterrupt();
                free_holes.push_back(ring);
            }
        }
    }

    for (const UInt32 ring : simple_rings)
    {
        checkInterrupt();
        if (ring_is_hole[ring])
            free_holes.push_back(ring);
        else
            shells.push_back(ring);
    }

    /// The holes of this part can be in the polygons of this part and of the parts before it.
    for (size_t i = free_holes_before; i < free_holes.size(); ++i)
    {
        checkInterruptAtStep(i);
        free_hole_shell_limits.push_back(static_cast<UInt32>(shells.size()));
    }
    return true;
}

bool PolygonAssembler::placeFreeHoles()
{
    if (free_holes.empty())
        return true;

    shell_boxes.clear();
    forEachWithInterrupt(shells, [&](UInt32 shell) { shell_boxes.push_back(ring_boxes[shell]); });
    shell_tree.build(shell_boxes);
    assignWithInterrupt(locator_of_shell, shells.size(), none);
    locators_used = 0;

    for (size_t i = 0; i < free_holes.size(); ++i)
    {
        const UInt32 hole = free_holes[i];
        const UInt32 shell_limit = free_hole_shell_limits[i];
        const Box & hole_box = ring_boxes[hole];
        const PointsView hole_points = ringPoints(hole);

        /// The shells in the order they were built.
        candidates.clear();
        shell_tree.query(hole_box, [&](UInt32 id)
        {
            if (id < shell_limit)
                candidates.push_back(id);
        });
        checkInterrupt(candidates.size() + 1);
        /// Equal numbers are one shell.
        interruptibleSort(candidates.begin(), candidates.end(), [](UInt32 a, UInt32 b) { return a < b; });

        /// The smallest shell that contains the hole (`PolygonBuilder.findEdgeRingContaining` of JTS).
        UInt32 min_shell = none;
        for (const UInt32 candidate : candidates)
        {
            checkInterrupt();
            const Box & shell_box = shell_boxes[candidate];
            if (boxEquals(shell_box, hole_box) || !boxContains(shell_box, hole_box))
                continue;

            if (locator_of_shell[candidate] == none)
            {
                if (locators_used == locators.size())
                {
                    growIfFullWithInterrupt(locators);
                    locators.emplace_back();
                }
                locators[locators_used].clear();
                locators[locators_used].add(ringPoints(shells[candidate]));
                locator_of_shell[candidate] = static_cast<UInt32>(locators_used);
                ++locators_used;
            }
            TopologyDetail::SegmentLocator & locator = locators[locator_of_shell[candidate]];

            /// The hole is in the shell if its first point that is not a vertex of the shell is. A point that is not
            /// on the boundary of the shell is not its vertex.
            const PointsView shell_points = ringPoints(shells[candidate]);
            bool is_decided = false;
            bool is_contained = false;
            for (size_t k = 0; k < hole_points.size() && k < max_common_vertices_to_skip; ++k)
            {
                const Int8 location = locator.locateInArea(hole_points[k]);
                if (location == TopologyDetail::LocationBoundary)
                {
                    const bool is_vertex = std::find(shell_points.begin(), shell_points.end(), hole_points[k]) != shell_points.end();
                    checkInterruptAfterPass(shell_points.size());
                    if (is_vertex)
                        continue;
                }
                is_decided = true;
                is_contained = location != TopologyDetail::LocationExterior;
                break;
            }
            if (!is_decided)
                return false;

            if (is_contained && (min_shell == none || boxContains(shell_boxes[min_shell], shell_box)))
                min_shell = candidate;
        }
        if (min_shell == none)
            return false;
        addHole(shells[min_shell], hole);
    }
    return true;
}

bool PolygonAssembler::build(const SegmentStrings & noded, Geometry & result)
{
    mergeEdges(noded);
    if (edges.empty())
        return true;
    graph.buildSeparateEdges(edges);

    const size_t half_edge_count = graph.halfEdgeCount();
    const size_t node_count = graph.node_first.size();

    assignWithInterrupt(next_max, half_edge_count, none);
    assignWithInterrupt(next_min, half_edge_count, none);
    assignWithInterrupt(max_ring_of, half_edge_count, none);
    assignWithInterrupt(min_ring_of, half_edge_count, none);
    assignWithInterrupt(depth_right, half_edge_count, depth_unset);
    assignWithInterrupt(is_result, half_edge_count, 0);
    assignWithInterrupt(node_ring, node_count, none);
    assignWithInterrupt(node_out_count, node_count, 0);
    assignWithInterrupt(node_linked_ring, node_count, none);
    assignWithInterrupt(depth_visited, node_count, 0);
    max_ring_count = 0;
    min_ring_count = 0;

    ring_points.clear();
    ring_ends.clear();
    ring_is_hole.clear();
    ring_boxes.clear();
    hole_first.clear();
    hole_last.clear();
    hole_next.clear();
    shells.clear();
    free_holes.clear();
    free_hole_shell_limits.clear();

    findSubgraphs();

    /// The parts in the descending order of their rightmost points. The ones with equal points stay in the order
    /// they were found (the order of their least nodes) if there are up to 16 parts, and are in the order of
    /// the sort of PostGIS otherwise.
    const size_t subgraph_count = subgraphs.size();
    subgraph_order.resize(subgraph_count);
    forEachIndexWithInterrupt(0, subgraph_count, [&](size_t i) { subgraph_order[i] = static_cast<UInt32>(i); });
    sortLikeLibstdcxx(subgraph_order.data(), subgraph_order.data() + subgraph_count, [&](UInt32 a, UInt32 b)
    {
        return subgraphs[a].rightmost > subgraphs[b].rightmost;
    });
    checkInterruptAfterPass(subgraph_count);

    subgraph_rank.resize(subgraph_count);
    resizeWithInterrupt(edge_rank, graph.edgeCount());
    for (size_t rank = 0; rank < subgraph_count; ++rank)
    {
        checkInterrupt();
        const UInt32 index = subgraph_order[rank];
        subgraph_rank[index] = static_cast<UInt32>(rank);
        forEachIndexWithInterrupt(subgraphs[index].begin, subgraphs[index].end, [&](size_t position)
        {
            edge_rank[walk_edges[position] >> 1] = static_cast<UInt32>(rank);
        });
    }

    has_chunk_tree = false;
    if (subgraph_count > 1)
    {
        subgraph_boxes.resize(subgraph_count);
        forEachIndexWithInterrupt(0, subgraph_count, [&](size_t i) { subgraph_boxes[i] = subgraphs[i].box; });
        subgraph_tree.build(subgraph_boxes);
    }

    /// The depths and the edges of the result.
    for (size_t rank = 0; rank < subgraph_count; ++rank)
    {
        const Subgraph & subgraph = subgraphs[subgraph_order[rank]];
        checkInterrupt(subgraph.end - subgraph.begin);
        const Point rightmost = graph.edgePoints(subgraph.rightmost_half_edge >> 1)[subgraph.rightmost_index];
        const Int32 outside_depth = rank == 0 ? 0 : outsideDepth(static_cast<UInt32>(rank), rightmost);
        if (!computeDepths(subgraph, outside_depth))
            return false;
        forEachIndexWithInterrupt(subgraph.begin, subgraph.end, [&](size_t position)
        {
            const UInt32 half_edge = walk_edges[position];
            is_result[half_edge] = depth_right[half_edge] >= 1 && depth_right[TopologyGraph::sym(half_edge)] <= 0;
        });
    }

    linkResultEdges();
    for (const UInt32 index : subgraph_order)
        if (!buildSubgraph(subgraphs[index]))
            return false;

    if (!placeFreeHoles())
        return false;

    for (const UInt32 shell : shells)
    {
        checkInterrupt();
        result.addPart(ringPoints(shell));
        for (UInt32 hole = hole_first[shell]; hole != none; hole = hole_next[hole])
        {
            checkInterrupt();
            result.addPart(ringPoints(hole));
        }
        result.endPolygon();
    }
    return true;
}

}
