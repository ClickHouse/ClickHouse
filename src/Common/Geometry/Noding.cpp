#include <Common/Geometry/Noding.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/NodingIntersection.h>

#include <base/defines.h>

#include <algorithm>
#include <cmath>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace Geo
{

using namespace NodingDetail;

namespace
{

/// The bounding boxes of two segments are not farther than `tolerance` from each other in both dimensions.
bool boxesOverlap(const Point & p1, const Point & p2, const Point & q1, const Point & q2, Float64 tolerance)
{
    if (std::min(p1.x, p2.x) > std::max(q1.x, q2.x) + tolerance || std::max(p1.x, p2.x) < std::min(q1.x, q2.x) - tolerance)
        return false;
    return !(std::min(p1.y, p2.y) > std::max(q1.y, q2.y) + tolerance || std::max(p1.y, p2.y) < std::min(q1.y, q2.y) - tolerance);
}

void checkSize(const SegmentStrings & strings)
{
    if (strings.points.size() >= std::numeric_limits<UInt32>::max() / 2)
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many points in the lines to node: {}", strings.points.size());
}

/// The positions of the points of the noded lines and of their nodes are 32-bit numbers as well.
void checkNodedSize(size_t count)
{
    if (count >= std::numeric_limits<UInt32>::max() / 2)
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
            "Too many points in the noded lines: {}. The lines have too many common points", count);
}

}

void Noder::buildChains(const SegmentStrings & strings, Float64 tolerance)
{
    checkSize(strings);
    chains.clear();
    chain_boxes.clear();

    const Point * points = strings.points.data();
    for (size_t string = 0; string < strings.size(); ++string)
    {
        checkInterrupt();
        const size_t begin = strings.begin(string);
        const size_t end = strings.end(string);
        if (end - begin < 2)
            continue;

        /// A monotone chain: consecutive segments whose directions are in one quadrant. Its segments do not intersect
        /// each other, and the bounding box of any part of it is the box of the ends of the part.
        size_t start = begin;
        do
        {
            const int chain_quadrant = quadrant(points[start], points[start + 1]);
            size_t last = start + 2;
            /// A line of millions of points that goes one way is one chain.
            while (last < end && quadrant(points[last - 1], points[last]) == chain_quadrant)
            {
                checkInterruptAtStep(last - start);
                ++last;
            }
            const size_t chain_end = last - 1;
            checkInterrupt(chain_end - start);

            /// Lines of tens of millions of points have as many chains, and their arrays are gigabytes.
            pushBackWithInterrupt(
                chains, Chain{static_cast<UInt32>(start), static_cast<UInt32>(chain_end), static_cast<UInt32>(string)});
            const Point & a = points[start];
            const Point & b = points[chain_end];
            pushBackWithInterrupt(
                chain_boxes,
                Box(Point(std::min(a.x, b.x) - tolerance, std::min(a.y, b.y) - tolerance),
                    Point(std::max(a.x, b.x) + tolerance, std::max(a.y, b.y) + tolerance)));
            start = chain_end;
        } while (start + 1 < end);
    }

    chain_tree.build(chain_boxes);
}

/// Calls `on_segments(string0, segment0, string1, segment1)` for every pair of segments of different chains
/// whose boxes are not farther than `tolerance` from each other; a segment is the position of its first point,
/// and the first segment is the one of the earlier chain. The search stops when a call returns true.
/// With `in_order` the pairs come chain by chain (the earlier chain of a pair is never before the one
/// of the previous pair), which costs a search of the index for every chain; otherwise in the order of the index.
template <typename OnSegments>
void Noder::forEachCandidatePair(const SegmentStrings & strings, Float64 tolerance, bool in_order, OnSegments && on_segments)
{
    buildChains(strings, tolerance);
    const Point * points = strings.points.data();

    struct Range
    {
        UInt32 begin0;
        UInt32 end0;
        UInt32 begin1;
        UInt32 end1;
    };
    /// A range is halved every time, so the depth is at most the logarithm of the number of points,
    /// and every step leaves at most three ranges behind.
    Range stack[4 * 34];

    auto on_chains = [&](UInt32 i, UInt32 j) -> bool
    {
        const Chain chain0 = chains[i];
        const Chain chain1 = chains[j];

        /// The search of two chains is about linear in their sizes, and the number of the pairs is not bounded
        /// by the size of the lines: the query is looked at here.
        checkInterrupt(chain0.end - chain0.begin + chain1.end - chain1.begin);

        size_t stack_size = 0;
        stack[stack_size] = Range{chain0.begin, chain0.end, chain1.begin, chain1.end};
        ++stack_size;
        while (stack_size != 0)
        {
            --stack_size;
            const Range range = stack[stack_size];
            if (range.end0 - range.begin0 == 1 && range.end1 - range.begin1 == 1)
            {
                /// Two chains that go along each other have as many pairs of segments as the product of their sizes.
                checkInterrupt();
                if (on_segments(chain0.string, range.begin0, chain1.string, range.begin1))
                    return true;
                continue;
            }
            if (!boxesOverlap(points[range.begin0], points[range.end0], points[range.begin1], points[range.end1], tolerance))
                continue;

            const UInt32 mid0 = range.begin0 + (range.end0 - range.begin0) / 2;
            const UInt32 mid1 = range.begin1 + (range.end1 - range.begin1) / 2;
            if (mid0 < range.end0)
            {
                if (mid1 < range.end1)
                {
                    stack[stack_size] = Range{mid0, range.end0, mid1, range.end1};
                    ++stack_size;
                }
                if (range.begin1 < mid1)
                {
                    stack[stack_size] = Range{mid0, range.end0, range.begin1, mid1};
                    ++stack_size;
                }
            }
            if (range.begin0 < mid0)
            {
                if (mid1 < range.end1)
                {
                    stack[stack_size] = Range{range.begin0, mid0, mid1, range.end1};
                    ++stack_size;
                }
                if (range.begin1 < mid1)
                {
                    stack[stack_size] = Range{range.begin0, mid0, range.begin1, mid1};
                    ++stack_size;
                }
            }
        }
        return false;
    };

    if (!in_order)
    {
        chain_tree.selfJoin([&](UInt32 i, UInt32 j) -> bool { return i < j ? on_chains(i, j) : on_chains(j, i); });
        return;
    }

    for (size_t i = 0; i < chains.size(); ++i)
    {
        checkInterrupt();
        const bool stopped = chain_tree.query(chain_boxes[i], [&](UInt32 j) -> bool
        {
            return j > i && on_chains(static_cast<UInt32>(i), j);
        });
        if (stopped)
            return;
    }
}

void Noder::addNode(const SegmentStrings & strings, UInt32 segment, const Point & point)
{
    /// A node at the end of the segment is a node at the start of the next one (or at the last vertex of the line).
    if (point == strings.points[segment + 1])
        ++segment;
    pushBackWithInterrupt(nodes, Node{segment, point});
}

void Noder::addEndpointsAndCollapses(const SegmentStrings & strings)
{
    const Point * points = strings.points.data();
    for (size_t string = 0; string < strings.size(); ++string)
    {
        const size_t begin = strings.begin(string);
        const size_t end = strings.end(string);
        checkInterrupt(end - begin + 1);
        if (end - begin < 2)
            continue;
        pushBackWithInterrupt(nodes, Node{static_cast<UInt32>(begin), points[begin]});
        pushBackWithInterrupt(nodes, Node{static_cast<UInt32>(end - 1), points[end - 1]});

        /// A line that goes to a vertex and straight back: the vertex is a node, or the two segments would make
        /// one piece that lies on itself.
        for (size_t i = begin; i + 2 < end; ++i)
        {
            checkInterruptAtStep(i - begin);
            if (points[i] == points[i + 2])
                pushBackWithInterrupt(nodes, Node{static_cast<UInt32>(i + 1), points[i + 1]});
        }
    }
}

void Noder::sortNodes(const SegmentStrings & strings)
{
    const Point * points = strings.points.data();
    const size_t point_count = strings.points.size();

    auto sort_and_unique = [&]
    {
        /// The order along the line: by the segment, and inside a segment its start first, then by the direction
        /// of the segment. Nodes at one place of one segment are one node.
        /// Lines with millions of crossings have as many nodes.
        interruptibleSort(nodes.begin(), nodes.end(), [&](const Node & a, const Node & b)
        {
            if (a.segment != b.segment)
                return a.segment < b.segment;
            if (a.point == b.point)
                return false;
            const Point & vertex = points[a.segment];
            if (a.point == vertex)
                return true;
            if (b.point == vertex)
                return false;
            /// Only a vertex can be a node of the last point of a line, so there is a next point here.
            const int segment_octant = a.segment + 1 < point_count ? octant(vertex, points[a.segment + 1]) : 0;
            return compareAlongSegment(segment_octant, a.point, b.point) < 0;
        });
        const size_t sorted_count = nodes.size();
        nodes.erase(
            std::unique(
                nodes.begin(), nodes.end(),
                [](const Node & a, const Node & b) { return a.segment == b.segment && a.point == b.point; }),
            nodes.end());
        checkInterruptAfterPass(sorted_count);
    };

    sort_and_unique();

    /// Two nodes at one place with exactly one vertex between them: the line goes to the vertex and back
    /// along itself. The vertex becomes a node.
    collapse_nodes.clear();
    size_t position = 0;
    for (size_t string = 0; string < strings.size(); ++string)
    {
        const size_t end = strings.end(string);
        const size_t first = position;
        while (position < nodes.size() && nodes[position].segment < end)
        {
            checkInterruptAtStep(position - first);
            if (position > first && nodes[position - 1].point == nodes[position].point)
            {
                const Node & previous = nodes[position - 1];
                const Node & current = nodes[position];
                size_t vertices_between = current.segment - previous.segment;
                const bool is_interior = !(current.point == points[current.segment]);
                if (!is_interior && vertices_between != 0)
                    --vertices_between;
                if (vertices_between == 1)
                    pushBackWithInterrupt(collapse_nodes, Node{previous.segment + 1, points[previous.segment + 1]});
            }
            ++position;
        }
        checkInterrupt(position - first + 1);
    }

    if (!collapse_nodes.empty())
    {
        appendWithInterrupt(nodes, collapse_nodes.data(), collapse_nodes.data() + collapse_nodes.size());
        sort_and_unique();
    }
}

void Noder::writeSplitStrings(const SegmentStrings & strings, SegmentStrings & output)
{
    const Point * points = strings.points.data();
    /// The pieces of the lines are gigabytes for lines of tens of millions of points: the memory for the points
    /// and for the nodes is taken at once, and what is added above that grows with a look at the query.
    reserveWithInterrupt(output.points, output.points.size() + strings.points.size() + nodes.size());

    size_t position = 0;
    for (size_t string = 0; string < strings.size(); ++string)
    {
        const size_t end = strings.end(string);
        const UInt32 tag = strings.tags[string];
        const size_t first = position;
        while (position < nodes.size() && nodes[position].segment < end)
        {
            checkInterruptAtStep(position - first);
            if (position > first)
            {
                const Node & from = nodes[position - 1];
                const Node & to = nodes[position];
                pushBackWithInterrupt(output.points, from.point);
                /// The vertices between the nodes: a line of millions of points that meets nothing is one piece.
                if (from.segment < to.segment)
                    appendWithInterrupt(output.points, points + from.segment + 1, points + to.segment + 1);
                if (!(to.point == points[to.segment]))
                    pushBackWithInterrupt(output.points, to.point);
                pushBackWithInterrupt(output.ends, output.points.size());
                pushBackWithInterrupt(output.tags, tag);
            }
            ++position;
        }
        /// The points of the line and its nodes were copied.
        checkInterrupt(end - strings.begin(string) + position - first + 1);
    }
}

void Noder::nodeFloating(const SegmentStrings & input, SegmentStrings & output)
{
    const Point * points = input.points.data();
    nodes.clear();

    SegmentCrossing crossing;
    forEachCandidatePair(input, 0.0, false, [&](UInt32 string0, UInt32 segment0, UInt32 string1, UInt32 segment1)
    {
        if (segment0 == segment1)
            return false;
        intersectSegments(points[segment0], points[segment0 + 1], points[segment1], points[segment1 + 1], crossing);
        if (crossing.count == 0)
            return false;

        /// Adjacent segments of a line always meet at their common vertex.
        if (string0 == string1 && crossing.count == 1 && (segment0 + 1 == segment1 || segment1 + 1 == segment0))
            return false;

        for (int i = 0; i < crossing.count; ++i)
        {
            addNode(input, segment0, crossing.points[i]);
            addNode(input, segment1, crossing.points[i]);
        }
        return false;
    });

    addEndpointsAndCollapses(input);
    sortNodes(input);
    writeSplitStrings(input, output);
}

bool Noder::isNoded(const SegmentStrings & strings)
{
    const Point * points = strings.points.data();
    bool found = false;

    SegmentCrossing crossing;
    forEachCandidatePair(strings, 0.0, false, [&](UInt32 string0, UInt32 segment0, UInt32 string1, UInt32 segment1)
    {
        if (segment0 == segment1)
            return false;

        const Point & p00 = points[segment0];
        const Point & p01 = points[segment0 + 1];
        const Point & p10 = points[segment1];
        const Point & p11 = points[segment1 + 1];

        intersectSegments(p00, p01, p10, p11, crossing);
        if (crossing.count != 0 && (crossing.isInteriorOf(p00, p01) || crossing.isInteriorOf(p10, p11)))
        {
            found = true;
            return true;
        }

        /// A vertex inside a line at the place of a vertex of another line (or of a vertex of the same line
        /// that is not its neighbour): the line had to be cut there.
        const bool is_adjacent = string0 == string1 && (segment0 + 1 == segment1 || segment1 + 1 == segment0);
        if (is_adjacent)
            return false;

        const bool is_end00 = segment0 == strings.begin(string0);
        const bool is_end01 = segment0 + 2 == strings.end(string0);
        const bool is_end10 = segment1 == strings.begin(string1);
        const bool is_end11 = segment1 + 2 == strings.end(string1);
        if ((p00 == p10 && !(is_end00 && is_end10)) || (p00 == p11 && !(is_end00 && is_end11))
            || (p01 == p10 && !(is_end01 && is_end10)) || (p01 == p11 && !(is_end01 && is_end11)))
        {
            found = true;
            return true;
        }
        return false;
    });

    return !found;
}


/// The snapping: a point is replaced by the nearest of the points seen before that are not farther from it
/// than the tolerance, and is remembered if there is none. The points are kept in a hash table of the cells of a grid
/// with the step of the tolerance, so the candidates are in the nine cells around the point.

namespace
{

Int64 snapCell(Float64 value, Float64 tolerance)
{
    const Float64 cell = std::floor(value / tolerance);
    /// The cells of coordinates that are too far for the grid are not distinguished: it costs time, not correctness.
    if (!(std::abs(cell) < 0x1p62))
        return 0;
    return static_cast<Int64>(cell);
}

/// The sums and the products wrap around, as in every hash function.
NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 snapHash(Int64 x, Int64 y)
{
    UInt64 hash = static_cast<UInt64>(x) * 0x9E3779B97F4A7C15ULL;
    hash ^= hash >> 29;
    hash += static_cast<UInt64>(y) * 0xC2B2AE3D27D4EB4FULL;
    hash ^= hash >> 32;
    hash *= 0xFF51AFD7ED558CCDULL;
    hash ^= hash >> 33;
    return hash;
}

/// The cell next to a cell (`offset` is -1, 0 or 1), in unsigned arithmetic: the cells at the ends of the range
/// wrap around, which is harmless.
NO_SANITIZE_UNSIGNED_OVERFLOW Int64 neighbourCell(Int64 cell, Int64 offset)
{
    return static_cast<Int64>(static_cast<UInt64>(cell) + static_cast<UInt64>(offset));
}

}

Point Noder::snap(const Point & point, Float64 tolerance)
{
    if (!(tolerance > 0))
        return point;

    /// Every vertex of the input is snapped before the pairs of the segments are looked at.
    checkInterrupt();
    if (snap_heads.empty())
        snap_heads.assign(1024, std::numeric_limits<UInt32>::max());

    constexpr UInt32 none = std::numeric_limits<UInt32>::max();
    const Int64 cell_x = snapCell(point.x, tolerance);
    const Int64 cell_y = snapCell(point.y, tolerance);
    size_t mask = snap_heads.size() - 1;

    bool has_match = false;
    Point match;
    Float64 match_distance = 0;
    for (Int64 dx = -1; dx <= 1; ++dx)
    {
        for (Int64 dy = -1; dy <= 1; ++dy)
        {
            const Int64 neighbour_x = neighbourCell(cell_x, dx);
            const Int64 neighbour_y = neighbourCell(cell_y, dy);
            for (UInt32 i = snap_heads[snapHash(neighbour_x, neighbour_y) & mask]; i != none; i = snap_next[i])
            {
                /// The cells that are too far for the grid are one cell with all their points.
                checkInterrupt();
                const Point & candidate = snap_points[i];
                /// The slot of the table can hold points of other cells too.
                if (snapCell(candidate.x, tolerance) != neighbour_x || snapCell(candidate.y, tolerance) != neighbour_y)
                    continue;
                const Float64 distance = pointDistance(point, candidate);
                if (!(distance <= tolerance))
                    continue;
                if (!has_match || distance < match_distance
                    || (distance == match_distance
                        && (candidate.x < match.x || (candidate.x == match.x && candidate.y <= match.y))))
                {
                    has_match = true;
                    match = candidate;
                    match_distance = distance;
                }
            }
        }
    }
    if (has_match)
        return match;

    if (snap_points.size() >= snap_heads.size())
    {
        assignWithInterrupt(snap_heads, snap_heads.size() * 2, none);
        mask = snap_heads.size() - 1;
        for (size_t i = 0; i < snap_points.size(); ++i)
        {
            checkInterruptAtStep(i);
            const size_t slot = snapHash(snapCell(snap_points[i].x, tolerance), snapCell(snap_points[i].y, tolerance)) & mask;
            snap_next[i] = snap_heads[slot];
            snap_heads[slot] = static_cast<UInt32>(i);
        }
    }

    checkNodedSize(snap_points.size());
    const size_t slot = snapHash(cell_x, cell_y) & mask;
    pushBackWithInterrupt(snap_next, snap_heads[slot]);
    snap_heads[slot] = static_cast<UInt32>(snap_points.size());
    pushBackWithInterrupt(snap_points, point);
    return point;
}

void Noder::nodeSnapping(const SegmentStrings & input, Float64 tolerance, SegmentStrings & output)
{
    snap_heads.clear();
    snap_next.clear();
    snap_points.clear();
    snapped.clear();

    /// Some points of every line are put into the index first, in a scattered order, as JTS does (there it keeps
    /// the tree of the index balanced; here it is done to choose the same representatives).
    for (size_t string = 0; string < input.size(); ++string)
    {
        checkInterrupt();
        const PointsView line = input.string(string);
        const size_t count = line.size() / 100;
        Float64 random = 0;
        for (size_t i = 0; i < count; ++i)
        {
            random += 0.6180339887498949;
            random -= std::floor(random);
            const size_t index = std::min(line.size() - 1, static_cast<size_t>(static_cast<Float64>(line.size()) * random));
            snap(line[index], tolerance);
        }
    }

    for (size_t string = 0; string < input.size(); ++string)
    {
        checkInterrupt();
        const size_t start = snapped.points.size();
        const PointsView line = input.string(string);
        for (size_t i = 0; i < line.size(); ++i)
        {
            checkInterruptAtStep(i);
            const Point snapped_point = snap(line[i], tolerance);
            if (snapped.points.size() == start || !(snapped.points.back() == snapped_point))
                pushBackWithInterrupt(snapped.points, snapped_point);
        }
        snapped.finish(start, input.tags[string]);
    }

    const Point * points = snapped.points.data();
    nodes.clear();

    auto near_vertex = [&](UInt32 source_segment, const Point & p, UInt32 segment, const Point & p0, const Point & p1)
    {
        if (pointDistance(p, p0) < tolerance || pointDistance(p, p1) < tolerance)
            return;
        if (pointToSegmentDistance(p, p0, p1) < tolerance)
        {
            addNode(snapped, segment, p);
            addNode(snapped, source_segment, p);
        }
    };

    SegmentCrossing crossing;
    /// The first point that is found of several points that are near to each other stays, and the rest are moved
    /// to it: the pairs are taken in the order of the lines, so that the result depends on the index as little as possible.
    forEachCandidatePair(snapped, 2 * tolerance, true, [&](UInt32 string0, UInt32 segment0, UInt32 string1, UInt32 segment1)
    {
        if (segment0 == segment1)
            return false;

        const Point p00 = points[segment0];
        const Point p01 = points[segment0 + 1];
        const Point p10 = points[segment1];
        const Point p11 = points[segment1 + 1];

        const bool is_adjacent = string0 == string1 && (segment0 + 1 == segment1 || segment1 + 1 == segment0);
        if (!is_adjacent)
        {
            intersectSegments(p00, p01, p10, p11, crossing);
            if (crossing.count == 1)
            {
                const Point snapped_point = snap(crossing.points[0], tolerance);
                addNode(snapped, segment0, snapped_point);
                addNode(snapped, segment1, snapped_point);
            }
        }

        /// A vertex that is near to a segment cuts it, even if they do not touch.
        near_vertex(segment0, p00, segment1, p10, p11);
        near_vertex(segment0, p01, segment1, p10, p11);
        near_vertex(segment1, p10, segment0, p00, p01);
        near_vertex(segment1, p11, segment0, p00, p01);
        return false;
    });

    addEndpointsAndCollapses(snapped);
    sortNodes(snapped);
    writeSplitStrings(snapped, output);
}


/// Snap-rounding (`SnapRoundingNoder` of JTS). A hot pixel is the cell of the grid around a node of the grid
/// where a vertex or an intersection point is. Every segment that passes through a hot pixel is cut at its node.

namespace
{

/// The segment `p0, p1` (in the units of the grid) passes through the pixel with the center `(hx, hy)`.
/// The pixel includes its left and bottom sides and does not include the top and right ones (`HotPixel` of JTS).
bool pixelIntersectsSegment(Float64 hx, Float64 hy, Point p0, Point p1)
{
    Point p = p0;
    Point q = p1;
    if (p.x > q.x)
        std::swap(p, q);

    const Float64 max_x = hx + 0.5;
    if (std::min(p.x, q.x) >= max_x)
        return false;
    const Float64 min_x = hx - 0.5;
    if (std::max(p.x, q.x) < min_x)
        return false;
    const Float64 max_y = hy + 0.5;
    if (std::min(p.y, q.y) >= max_y)
        return false;
    const Float64 min_y = hy - 0.5;
    if (std::max(p.y, q.y) < min_y)
        return false;

    /// A vertical or a horizontal segment in the range of the pixel in both dimensions passes through it.
    if (p.x == q.x || p.y == q.y)
        return true;

    /// Otherwise the corners of the pixel must be on both sides of the segment; a segment through a corner counts
    /// only if it enters the pixel there.
    const int upper_left = orientation(p, q, Point(min_x, max_y));
    if (upper_left == 0)
        return !(p.y < q.y);
    const int upper_right = orientation(p, q, Point(max_x, max_y));
    if (upper_right == 0)
        return !(p.y > q.y);
    if (upper_left != upper_right)
        return true;
    const int lower_left = orientation(p, q, Point(min_x, min_y));
    if (lower_left == 0 || lower_left != upper_left)
        return true;
    const int lower_right = orientation(p, q, Point(max_x, min_y));
    if (lower_right == 0)
        return !(p.y < q.y);
    return lower_left != lower_right || lower_right != upper_right;
}

bool pixelContainsPoint(Float64 hx, Float64 hy, Float64 x, Float64 y)
{
    return !(x >= hx + 0.5) && !(x < hx - 0.5) && !(y >= hy + 0.5) && !(y < hy - 0.5);
}

bool lessPoint(const Point & a, const Point & b)
{
    return a.x < b.x || (a.x == b.x && a.y < b.y);
}

}

void Noder::nodeSnapRounding(const SegmentStrings & input, Float64 grid, SegmentStrings & output)
{
    const Float64 grid_size = gridCellSize(grid);
    if (grid == 0 || !std::isfinite(grid) || !(grid_size > 0) || !std::isfinite(grid_size))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The precision grid must be a scale (a positive number) or minus the size of a cell (a negative number), got {}", grid);

    const Point * points = input.points.data();
    const Float64 nearness = grid_size / 100;

    /// 1. The intersection points, and the vertices that are very near to a segment: the lines get nodes there,
    /// and the pixels of these points are nodes from the start.
    nodes.clear();
    pixel_points.clear();
    pixel_is_node.clear();

    auto near_vertex = [&](const Point & p, UInt32 segment, const Point & p0, const Point & p1)
    {
        if (pointDistance(p, p0) < nearness || pointDistance(p, p1) < nearness)
            return;
        if (pointToSegmentDistance(p, p0, p1) < nearness)
        {
            pushBackWithInterrupt(pixel_points, roundToGrid(p, grid));
            addNode(input, segment, p);
        }
    };

    SegmentCrossing crossing;
    forEachCandidatePair(input, nearness, false, [&](UInt32, UInt32 segment0, UInt32, UInt32 segment1)
    {
        if (segment0 == segment1)
            return false;

        const Point & p00 = points[segment0];
        const Point & p01 = points[segment0 + 1];
        const Point & p10 = points[segment1];
        const Point & p11 = points[segment1 + 1];

        intersectSegments(p00, p01, p10, p11, crossing);
        if (crossing.count != 0 && (crossing.isInteriorOf(p00, p01) || crossing.isInteriorOf(p10, p11)))
        {
            for (int i = 0; i < crossing.count; ++i)
            {
                pushBackWithInterrupt(pixel_points, roundToGrid(crossing.points[i], grid));
                addNode(input, segment0, crossing.points[i]);
                addNode(input, segment1, crossing.points[i]);
            }
            return false;
        }

        near_vertex(p00, segment1, p10, p11);
        near_vertex(p01, segment1, p10, p11);
        near_vertex(p10, segment0, p00, p01);
        near_vertex(p11, segment0, p00, p01);
        return false;
    });

    /// 2. The pixels: of the points above (twice, to mark them as nodes) and of all vertices.
    /// A pixel where two or more of them are is a node.
    const size_t intersection_count = pixel_points.size();
    reserveWithInterrupt(pixel_points, 2 * intersection_count + input.points.size());
    for (size_t i = 0; i < intersection_count; ++i)
    {
        checkInterruptAtStep(i);
        pushBackWithInterrupt(pixel_points, pixel_points[i]);
    }
    forEachWithInterrupt(input.points, [&](const Point & point) { pixel_points.push_back(roundToGrid(point, grid)); });
    /// There are as many pixels as points and crossings.
    checkInterrupt(pixel_points.size());
    interruptibleSort(pixel_points.begin(), pixel_points.end(), [](const Point & a, const Point & b) { return lessPoint(a, b); });

    size_t pixel_count = 0;
    for (size_t i = 0; i < pixel_points.size();)
    {
        checkInterrupt();
        size_t j = i + 1;
        while (j < pixel_points.size() && pixel_points[j] == pixel_points[i])
        {
            checkInterruptAtStep(j - i);
            ++j;
        }
        pixel_points[pixel_count] = pixel_points[i];
        ++pixel_count;
        pushBackWithInterrupt(pixel_is_node, j - i > 1);
        i = j;
    }
    pixel_points.resize(pixel_count);
    checkNodedSize(pixel_count);

    pixel_boxes.clear();
    pixel_boxes.reserve(pixel_count);
    forEachWithInterrupt(pixel_points, [&](const Point & point) { pixel_boxes.emplace_back(point, point); });
    pixel_tree.build(pixel_boxes);

    /// The pixels are tested in the units of the grid, where they are squares of the size one around integer points.
    /// The coordinates get there the same way as the rounding does it, so that a point is in the pixel it is rounded to.
    const bool is_unit_grid = grid == 1.0;
    auto to_grid_units = [&](const Point & point)
    {
        return is_unit_grid ? point : Point(toGridUnits(point.x, grid), toGridUnits(point.y, grid));
    };
    auto pixel_center = [&](const Point & pixel)
    {
        return is_unit_grid ? pixel : Point(std::floor(toGridUnits(pixel.x, grid) + 0.5), std::floor(toGridUnits(pixel.y, grid) + 0.5));
    };

    /// 3. Every line with its nodes of the step 1 inserted: its segments are rounded and cut at the hot pixels
    /// they pass through.
    sortNodes(input);
    rounded.clear();
    Vector<Node> & snap_nodes = collapse_nodes;
    snap_nodes.clear();

    /// A line gets a node in every hot pixel it passes through, so long lines that lie in one row of pixels get nodes
    /// at all the vertices of each other, and at the vertices of everything else in the row: k long lines next to
    /// a line of p vertices get k * p nodes, though they have k + p points and no intersections. The lines of a usual
    /// geometry get a few nodes for a point. A number of nodes that is both large by itself and far more than the points
    /// and the common points of the lines is refused instead of taking all the memory: the memory of the noder
    /// stays proportional to the size of the lines and to the number of their common points.
    const size_t max_snap_nodes = 64 * (input.points.size() + nodes.size()) + (size_t(1) << 24);
    size_t position = 0;
    for (size_t string = 0; string < input.size(); ++string)
    {
        checkInterrupt();
        const size_t begin = input.begin(string);
        const size_t end = input.end(string);

        noded_line.clear();
        for (size_t i = begin; i < end; ++i)
        {
            checkInterruptAtStep(i - begin);
            if (noded_line.empty() || !(noded_line.back() == points[i]))
                pushBackWithInterrupt(noded_line, points[i]);
            for (; position < nodes.size() && nodes[position].segment == i; ++position)
            {
                checkInterrupt();
                if (!(noded_line.back() == nodes[position].point))
                    pushBackWithInterrupt(noded_line, nodes[position].point);
            }
        }

        const size_t start = rounded.points.size();
        for (size_t i = 0; i < noded_line.size(); ++i)
        {
            checkInterruptAtStep(i);
            const Point rounded_point = roundToGrid(noded_line[i], grid);
            if (rounded.points.size() == start || !(rounded.points.back() == rounded_point))
                pushBackWithInterrupt(rounded.points, rounded_point);
        }
        if (!rounded.finish(start, input.tags[string]))
            continue;
        checkNodedSize(rounded.points.size());

        size_t rounded_index = start;
        for (size_t i = 0; i + 1 < noded_line.size(); ++i)
        {
            /// A segment that is rounded to a point is no segment of the rounded line.
            const Point p0 = noded_line[i];
            const Point p1 = noded_line[i + 1];
            checkInterrupt();
            if (roundToGrid(p1, grid) == rounded.points[rounded_index])
                continue;

            const Point scaled0 = to_grid_units(p0);
            const Point scaled1 = to_grid_units(p1);
            const Box query(
                Point(std::min(p0.x, p1.x) - grid_size, std::min(p0.y, p1.y) - grid_size),
                Point(std::max(p0.x, p1.x) + grid_size, std::max(p0.y, p1.y) + grid_size));
            pixel_tree.query(query, [&](UInt32 pixel)
            {
                /// A long segment has many pixels in its box.
                checkInterrupt();
                const Point center = pixel_center(pixel_points[pixel]);
                /// The pixel of an end of the segment that is not a node: the end is there already.
                if (!pixel_is_node[pixel]
                    && (pixelContainsPoint(center.x, center.y, scaled0.x, scaled0.y)
                        || pixelContainsPoint(center.x, center.y, scaled1.x, scaled1.y)))
                    return;
                if (pixelIntersectsSegment(center.x, center.y, scaled0, scaled1))
                {
                    UInt32 segment = static_cast<UInt32>(rounded_index);
                    if (pixel_points[pixel] == rounded.points[segment + 1])
                        ++segment;
                    pushBackWithInterrupt(snap_nodes, Node{segment, pixel_points[pixel]});
                    pixel_is_node[pixel] = 1;
                }
            });
            if (snap_nodes.size() > max_snap_nodes)
                throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                    "The lines get too many nodes on the precision grid with the cells of the size {} (more than {}): "
                    "many long lines are nearer to each other than the size of a cell",
                    grid_size, max_snap_nodes);
            ++rounded_index;
        }
    }

    /// 4. A vertex inside a rounded line that is in a node pixel is a node of the line too.
    nodes.clear();
    nodes.swap(snap_nodes);
    for (size_t string = 0; string < rounded.size(); ++string)
    {
        checkInterrupt();
        const size_t begin = rounded.begin(string);
        const size_t end = rounded.end(string);
        for (size_t i = begin + 1; i + 1 < end; ++i)
        {
            checkInterrupt();
            const Point & point = rounded.points[i];
            auto it = std::lower_bound(pixel_points.begin(), pixel_points.end(), point, lessPoint);
            if (it != pixel_points.end() && *it == point && pixel_is_node[it - pixel_points.begin()])
                pushBackWithInterrupt(nodes, Node{static_cast<UInt32>(i), point});
        }
    }

    addEndpointsAndCollapses(rounded);
    sortNodes(rounded);
    writeSplitStrings(rounded, output);
}

void Noder::node(const SegmentStrings & input, const NodingOptions & options, SegmentStrings & output)
{
    output.clear();
    checkSize(input);
    checkInterrupt(input.points.size());
    switch (options.method)
    {
        case NodingMethod::Floating:
            nodeFloating(input, output);
            break;
        case NodingMethod::Snapping:
            nodeSnapping(input, options.tolerance, output);
            break;
        case NodingMethod::SnapRounding:
            nodeSnapRounding(input, options.scale, output);
            break;
    }
    checkNodedSize(output.points.size());
}

}

}
