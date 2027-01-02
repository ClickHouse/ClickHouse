#include <Common/Geometry/Noding.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/NodingIntersection.h>
#include <Common/Geometry/TopologyGraph.h>
#include <Common/Geometry/TopologyScaling.h>

#include <algorithm>
#include <cmath>
#include <numbers>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace Geo
{

using namespace TopologyDetail;

namespace
{

bool lessPoint(const Point & a, const Point & b)
{
    return a.x < b.x || (a.x == b.x && a.y < b.y);
}

/// Joins the edges of the graph into lines through the nodes where exactly two edges meet (`LineMerger` of JTS):
/// first the lines that start in the other nodes, in the order of the coordinates of the nodes and of the directions
/// of the edges, then the closed lines that have no such node. A line gets the direction of the majority of its edges.
void mergeLines(const TopologyGraph & graph, Vector<UInt32> & degree, Vector<UInt8> & is_marked, FlatMultiLineString & merged)
{
    const size_t node_count = graph.node_edge.size();
    assignWithInterrupt(degree, node_count, 0);
    forEachIndexWithInterrupt(0, graph.halfEdgeCount(), [&](size_t i) { ++degree[graph.node_of[i]]; });
    assignWithInterrupt(is_marked, graph.edgeCount(), 0);
    merged.clear();

    auto build_line = [&](UInt32 start)
    {
        const size_t begin = merged.points.size();
        size_t forward_count = 0;
        size_t reverse_count = 0;
        UInt32 current = start;
        do
        {
            const PointsView edge_points = graph.edgePoints(current >> 1);
            checkInterrupt(edge_points.size());
            const bool is_first = merged.points.size() == begin;
            if (TopologyGraph::isForward(current))
            {
                ++forward_count;
                for (size_t i = is_first ? 0 : 1; i < edge_points.size(); ++i)
                {
                    checkInterruptAtStep(i);
                    pushBackWithInterrupt(merged.points, edge_points[i]);
                }
            }
            else
            {
                ++reverse_count;
                for (size_t i = edge_points.size() - (is_first ? 0 : 1); i > 0; --i)
                {
                    checkInterruptAtStep(i);
                    pushBackWithInterrupt(merged.points, edge_points[i - 1]);
                }
            }
            is_marked[current >> 1] = 1;

            const UInt32 back = TopologyGraph::sym(current);
            const UInt32 to_node = graph.node_of[back];
            if (degree[to_node] != 2)
                break;
            const UInt32 first = graph.node_first[to_node];
            current = first == back ? graph.origin_next[first] : first;
        } while (current != start);

        if (reverse_count > forward_count)
            reverseWithInterrupt(merged.points.data() + begin, merged.points.data() + merged.points.size());
        pushBackWithInterrupt(merged.line_ends, merged.points.size());
    };

    auto build_lines_from = [&](size_t node)
    {
        checkInterrupt();
        const UInt32 first = graph.node_first[node];
        UInt32 half_edge = first;
        do
        {
            checkInterrupt();
            if (!is_marked[half_edge >> 1])
                build_line(half_edge);
            half_edge = graph.origin_next[half_edge];
        } while (half_edge != first);
    };

    for (size_t node = 0; node < node_count; ++node)
    {
        checkInterruptAtStep(node);
        if (degree[node] != 2)
            build_lines_from(node);
    }
    for (size_t node = 0; node < node_count; ++node)
    {
        checkInterruptAtStep(node);
        if (degree[node] == 2)
            build_lines_from(node);
    }
}

}

Float64 safeGridScale(Float64 magnitude)
{
    constexpr int max_robust_digits = 14;
    if (!(magnitude > 0) || !std::isfinite(magnitude))
        return 1e14;
    const int digits = static_cast<int>(std::log(magnitude) / std::numbers::ln10 + 1.0);
    /// The scale stays a finite number for the smallest coordinates too.
    const int exponent = std::clamp(max_robust_digits - digits, -300, 300);
    return NodingDetail::gridOfScale(std::pow(10.0, exponent));
}

struct LineNodingWorkspace::Impl
{
    Noder noder;
    SegmentStrings input;
    SegmentStrings noded;
    SegmentStrings noded_again;
    TopologyGraph graph;

    /// For the merging of the pieces: by node and by edge.
    Vector<UInt32> degree;
    Vector<UInt8> is_marked;
    FlatMultiLineString merged;

    /// The ends of the lines of the argument.
    Vector<Point> ends;

    ShiftedGeometries shifted;
};

LineNodingWorkspace::LineNodingWorkspace() : impl(std::make_unique<Impl>())
{
}

LineNodingWorkspace::~LineNodingWorkspace() = default;

void node(const GeometryView & geometry, Geometry & result)
{
    LineNodingWorkspace().node(geometry, result);
}

void LineNodingWorkspace::node(const GeometryView & geometry, Geometry & result)
{
    if (geometry.dimension != Dimension::Linear)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Only lines can be noded: the geometry must be a LineString or a MultiLineString");

    SegmentStrings & input = impl->input;
    input.clear();
    Float64 magnitude = 0;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        for (size_t i = 0; i < part.size; ++i)
        {
            checkInterruptAtStep(i);
            const Point & point = part.data[i];
            if (!std::isfinite(point.x) || !std::isfinite(point.y))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The coordinates of a geometry must be finite numbers");
            magnitude = std::max({magnitude, std::abs(point.x), std::abs(point.y)});
        }
        input.add(part.points(), 0);
    }

    if (const int shift = extremeShift(magnitude); shift != 0)
    {
        /// The coordinates of extreme magnitudes are moved to the usual ones and back (`TopologyScaling.h`).
        impl->shifted.assign(std::span<const GeometryView>(&geometry, 1), shift);
        node(impl->shifted.views[0], result);
        shiftPoints(result.points, -shift);
        return;
    }

    /// Nothing to node: an empty geometry of the type of the argument, as in PostGIS.
    result.clear(geometry.type == GeometryType::MultiLineString ? GeometryType::MultiLineString : GeometryType::LineString);
    if (input.empty())
        return;

    /// The noding in floating point is repeated while it finds new intersections, as PostGIS does it
    /// (`IteratedNoder` of JTS); if it does not come to an end, the lines are noded by snap-rounding.
    Noder & noder = impl->noder;
    SegmentStrings & noded = impl->noded;
    SegmentStrings & noded_again = impl->noded_again;
    noder.node(input, NodingOptions{}, noded);
    bool is_noded = noder.isNoded(noded);
    constexpr int max_iterations = 5;
    for (int i = 1; i < max_iterations && !is_noded; ++i)
    {
        noder.node(noded, NodingOptions{}, noded_again);
        /// A repeated noding adds only the few points that the previous one missed. If the lines grow much instead,
        /// the noding in floating point does not converge (wrong points make new wrong intersections), and every
        /// iteration would multiply the number of the points.
        const bool is_growing = noded_again.points.size() > 2 * noded.points.size();
        std::swap(noded, noded_again);
        if (is_growing)
            break;
        is_noded = noder.isNoded(noded);
    }
    if (!is_noded)
    {
        NodingOptions options;
        options.method = NodingMethod::SnapRounding;
        options.scale = safeGridScale(magnitude);
        noder.node(input, options, noded);
    }

    /// Pieces that coincide become one edge.
    TopologyGraph & graph = impl->graph;
    if (!graph.buildPlainEdges(noded))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot node the lines: {}", graph.failure);

    FlatMultiLineString & merged = impl->merged;
    mergeLines(graph, impl->degree, impl->is_marked, merged);

    /// PostGIS cuts the lines again at the ends of the lines of the argument (of the ones of no length as well).
    Vector<Point> & ends = impl->ends;
    ends.clear();
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        if (part.size == 0)
            continue;
        pushBackWithInterrupt(ends, Point(part.data[0].x + 0.0, part.data[0].y + 0.0));
        pushBackWithInterrupt(ends, Point(part.data[part.size - 1].x + 0.0, part.data[part.size - 1].y + 0.0));
    }
    /// The argument can have millions of lines.
    interruptibleSort(ends.begin(), ends.end(), [](const Point & a, const Point & b) { return lessPoint(a, b); });
    const size_t end_count = ends.size();
    ends.erase(std::unique(ends.begin(), ends.end()), ends.end());
    checkInterruptAfterPass(end_count);

    result.clear(GeometryType::MultiLineString);
    for (size_t i = 0; i < merged.lineCount(); ++i)
    {
        const PointsView line = merged.line(i);
        checkInterrupt(line.size());
        result.add(line[0]);
        for (size_t j = 1; j < line.size(); ++j)
        {
            checkInterruptAtStep(j);
            result.add(line[j]);
            if (j + 1 < line.size() && std::binary_search(ends.begin(), ends.end(), line[j], lessPoint))
            {
                result.endPart();
                result.add(line[j]);
            }
        }
        result.endPart();
    }

    if (result.part_ends.empty())
        result.clear(GeometryType::LineString);
    result.unwrapSingle();
}

}

}
