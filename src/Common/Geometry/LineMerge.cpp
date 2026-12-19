#include <Common/Geometry/LineMerge.h>

#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/Predicates.h>

#include <algorithm>
#include <limits>

namespace DB::Geo
{

namespace
{

constexpr size_t no_edge = std::numeric_limits<size_t>::max();

/// A line in one of its two directions. The edges number `2 * k` and `2 * k + 1` are the line number `k`
/// forward and reversed.
struct DirectedEdge
{
    /// The first point (the node) and the next distinct point, which gives the direction at the node.
    Point from;
    Point direction;
    size_t part = 0;
    size_t from_node = 0;
    UInt8 quadrant = 0;
};

/// The quarter of the plane of a direction, counterclockwise from the positive direction of the `x` axis.
UInt8 quadrantOf(const Point & from, const Point & to)
{
    const Float64 dx = to.x - from.x;
    const Float64 dy = to.y - from.y;
    if (dx >= 0)
        return dy >= 0 ? 0 : 3;
    return dy >= 0 ? 1 : 2;
}

/// The order of the edges around a node: by the angle of the direction, counterclockwise. Inside a quarter
/// the angle is compared exactly by the side of one direction relative to the other one.
bool isBeforeAroundNode(const DirectedEdge & a, const DirectedEdge & b)
{
    if (a.quadrant != b.quadrant)
        return a.quadrant < b.quadrant;
    return sideExact(b.from, b.direction, a.direction) < 0;
}

void lineMergeImpl(const GeometryView & geometry, bool directed, Geometry & result)
{
    if (isEmpty(geometry))
    {
        result.assign(geometry);
        result.ringToPolygon();
        return;
    }

    result.clear(GeometryType::MultiLineString);
    if (geometry.dimension == Dimension::Pointlike)
        return;

    /// The edges of the lines that have at least two distinct points.
    Vector<DirectedEdge> edges;
    edges.reserve(2 * geometry.parts.size());
    for (size_t part_index = 0; part_index < geometry.parts.size(); ++part_index)
    {
        const Part & part = geometry.parts[part_index];
        checkInterrupt();
        if (part.size < 2)
            continue;
        const Point & first = part.data[0];
        const Point & last = part.data[part.size - 1];
        /// A line can begin and end with millions of equal points.
        size_t after_first = 1;
        while (after_first < part.size && part.data[after_first] == first)
            ++after_first;
        checkInterruptAfterPass(after_first);
        if (after_first == part.size)
            continue;
        size_t before_last = part.size - 1;
        while (part.data[before_last] == last)
            --before_last;
        checkInterruptAfterPass(part.size - before_last);

        DirectedEdge forward;
        forward.from = first;
        forward.direction = part.data[after_first];
        forward.part = part_index;
        forward.quadrant = quadrantOf(forward.from, forward.direction);
        edges.push_back(forward);

        DirectedEdge reverse;
        reverse.from = last;
        reverse.direction = part.data[before_last];
        reverse.part = part_index;
        reverse.quadrant = quadrantOf(reverse.from, reverse.direction);
        edges.push_back(reverse);
    }
    const size_t edge_count = edges.size();
    if (edge_count == 0)
        return;

    /// The nodes are the distinct first points of the edges, in the order of `x`, then `y`. `out_edges` has the edges
    /// that go out of every node: they start in the order of the lines (a line that returns to its node: forward first).
    Vector<size_t> out_edges(edge_count);
    for (size_t i = 0; i < edge_count; ++i)
        out_edges[i] = i;
    checkInterruptAfterPass(edge_count);
    /// There can be millions of lines.
    interruptibleSort(out_edges.begin(), out_edges.end(), [&](size_t a, size_t b)
    {
        const Point & p = edges[a].from;
        const Point & q = edges[b].from;
        if (p.x != q.x)
            return p.x < q.x;
        if (p.y != q.y)
            return p.y < q.y;
        return a < b;
    });
    Vector<size_t> node_begin;
    for (size_t i = 0; i < edge_count; ++i)
    {
        checkInterruptAtStep(i);
        if (i == 0 || !(edges[out_edges[i]].from == edges[out_edges[i - 1]].from))
            node_begin.push_back(i);
        edges[out_edges[i]].from_node = node_begin.size() - 1;
    }
    const size_t node_count = node_begin.size();
    node_begin.push_back(edge_count);

    /// Counterclockwise around every node. Edges of the same direction stay in the order of the lines, which is
    /// the order of their numbers: the edges of a node are in this order now. With the numbers in the comparison
    /// no two edges are equivalent, so the sort does not have to be a stable one, and it can look at the query:
    /// millions of lines can start in one node.
    for (size_t node = 0; node < node_count; ++node)
    {
        interruptibleSort(out_edges.begin() + node_begin[node], out_edges.begin() + node_begin[node + 1],
            [&](size_t a, size_t b)
            {
                if (isBeforeAroundNode(edges[a], edges[b]))
                    return true;
                if (isBeforeAroundNode(edges[b], edges[a]))
                    return false;
                return a < b;
            });
    }

    auto is_forward = [](size_t edge) { return (edge & 1) == 0; };
    auto to_node = [&](size_t edge) { return edges[edge ^ 1].from_node; };

    /// A chain passes through a node where exactly two lines end. If the lines are directed, one of them must come
    /// to the node and the other one must leave it.
    auto can_pass_through = [&](size_t node)
    {
        if (node_begin[node + 1] - node_begin[node] != 2)
            return false;
        return !directed || is_forward(out_edges[node_begin[node]]) != is_forward(out_edges[node_begin[node] + 1]);
    };

    auto next_edge = [&](size_t edge)
    {
        const size_t node = to_node(edge);
        if (!can_pass_through(node))
            return no_edge;
        const size_t first = out_edges[node_begin[node]];
        return first == (edge ^ 1) ? out_edges[node_begin[node] + 1] : first;
    };

    Vector<UInt8> is_line_used(edge_count / 2, 0);

    auto append_chain = [&](size_t start)
    {
        const size_t begin = result.points.size();
        size_t forward_count = 0;
        size_t reverse_count = 0;
        size_t edge = start;
        /// A chain has no more edges than there are lines; the bound is for a graph that would be inconsistent.
        for (size_t step = 0; step < edge_count; ++step)
        {
            is_line_used[edge / 2] = 1;
            const Part & part = geometry.parts[edges[edge].part];
            checkInterrupt(part.size);
            if (is_forward(edge))
            {
                ++forward_count;
                for (size_t i = 0; i < part.size; ++i)
                {
                    /// The points are counted above, but a line of millions of points is a long loop by itself.
                    checkInterruptAtStep(i);
                    if (result.points.size() == begin || !(result.points.back() == part.data[i]))
                        result.add(part.data[i]);
                }
            }
            else
            {
                ++reverse_count;
                for (size_t i = part.size; i > 0; --i)
                {
                    checkInterruptAtStep(i);
                    if (result.points.size() == begin || !(result.points.back() == part.data[i - 1]))
                        result.add(part.data[i - 1]);
                }
            }

            edge = next_edge(edge);
            if (edge == no_edge || edge == start)
                break;
        }
        /// The direction of the majority of the lines.
        if (reverse_count > forward_count)
            reverseWithInterrupt(result.points.data() + begin, result.points.data() + result.points.size());
        result.endPart();
    };

    auto append_chains_from = [&](size_t node)
    {
        for (size_t i = node_begin[node]; i < node_begin[node + 1]; ++i)
        {
            const size_t edge = out_edges[i];
            if (is_line_used[edge / 2] || (directed && !is_forward(edge)))
                continue;
            append_chain(edge);
        }
    };

    /// First the chains between the nodes where chains end, then what is left: the closed chains.
    for (size_t node = 0; node < node_count; ++node)
    {
        checkInterrupt();
        if (!can_pass_through(node))
            append_chains_from(node);
    }
    for (size_t node = 0; node < node_count; ++node)
    {
        checkInterrupt();
        if (can_pass_through(node))
            append_chains_from(node);
    }

    result.unwrapSingle();
}

}

void lineMerge(const GeometryView & geometry, Geometry & result)
{
    lineMergeImpl(geometry, false, result);
}

void lineMergeDirected(const GeometryView & geometry, bool directed, Geometry & result)
{
    lineMergeImpl(geometry, directed, result);
}

}
