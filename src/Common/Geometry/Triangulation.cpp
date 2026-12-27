#include <Common/Geometry/Triangulation.h>

#include <Common/Exception.h>
#include <Common/Geometry/Envelope.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/TopologyScaling.h>
#include <Common/Geometry/TriangulationPredicates.h>
#include <Common/Geometry/TriangulationQuadEdge.h>

#include <algorithm>
#include <cmath>
#include <limits>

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

using Detail::QuadEdgeSubdivision;
using Edge = QuadEdgeSubdivision::Edge;

bool lessByCoordinates(const Point & a, const Point & b)
{
    return a.x < b.x || (a.x == b.x && a.y < b.y);
}

/// The distinct points of the geometry in the order of x, then y.
void collectSites(const GeometryView & geometry, Vector<Point> & sites)
{
    sites.clear();
    sites.reserve(pointCount(geometry));
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        /// A part of millions of points is copied in blocks, with a look at the query between them.
        appendWithInterrupt(sites, part.data, part.data + part.size);
    }
    /// PostGIS fails on such points too; and they cannot be sorted.
    forEachWithInterrupt(sites, [](const Point & point)
    {
        if (!std::isfinite(point.x) || !std::isfinite(point.y))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot triangulate points with coordinates that are not finite");
    });
    interruptibleSort(sites.begin(), sites.end(), [](const Point & a, const Point & b) { return lessByCoordinates(a, b); });
    sites.erase(std::unique(sites.begin(), sites.end()), sites.end());
    checkInterruptAfterPass(sites.size());
}

/// The bounding box of the sites (they are sorted by x).
Box envelopeOfSites(const Vector<Point> & sites)
{
    Box box(sites.front(), sites.front());
    box.max_corner.x = sites.back().x;
    forEachWithInterrupt(sites, [&](const Point & point)
    {
        box.min_corner.y = std::min(box.min_corner.y, point.y);
        box.max_corner.y = std::max(box.max_corner.y, point.y);
    });
    return box;
}

/// The test of a point against the circle of a triangle multiplies four differences of coordinates, and the centre
/// of the circle is made of products of three: with sites of extreme magnitudes these are infinite or have no digits.
/// Such sites, with their bounding box, are moved to the usual magnitudes, and the callers move the results back
/// (`TopologyScaling.h`). Returns the exponent of the power of two that the sites were multiplied by.
int moveSitesToUsualMagnitude(Vector<Point> & sites, Box & envelope)
{
    const Float64 magnitude = std::max(
        {std::abs(envelope.min_corner.x), std::abs(envelope.max_corner.x), std::abs(envelope.min_corner.y), std::abs(envelope.max_corner.y)});
    const int shift = TopologyDetail::extremeShift(magnitude, TopologyDetail::usual_exponent_of_four);
    if (shift == 0) [[likely]]
        return 0;

    TopologyDetail::shiftPoints(sites, shift);
    /// Sites that are hundreds of orders of magnitude less than the largest one can become equal.
    sites.erase(std::unique(sites.begin(), sites.end()), sites.end());
    envelope = envelopeOfSites(sites);
    return shift;
}

/// The traversals go over the subdivision in the same order as `QuadEdgeSubdivision` of JTS, from its first edge
/// with a stack: the order of the triangles and of the edges in the results follows from it.
struct Traversal
{
    /// By directed edge of the triangulation (two per quartet).
    Vector<UInt8> visited;
    Vector<Edge> stack;

    static size_t slot(Edge e) { return e >> 1; }

    void start(const QuadEdgeSubdivision & subdivision)
    {
        assignWithInterrupt(visited, subdivision.quartetCount() * 2, 0);
        stack.clear();
        stack.push_back(subdivision.startingEdge());
    }
};

/// Calls `f(const Edge * triangle_edges)` for every triangle: the three edges that have the triangle on the left.
/// The face outside of the frame has three edges too and is visited if `include_frame`.
template <typename F>
void visitTriangles(const QuadEdgeSubdivision & subdivision, Traversal & traversal, bool include_frame, F && f)
{
    traversal.start(subdivision);
    auto & visited = traversal.visited;
    auto & stack = traversal.stack;
    while (!stack.empty())
    {
        const Edge edge = stack.back();
        stack.pop_back();
        if (visited[Traversal::slot(edge)])
            continue;

        checkInterrupt();
        Edge triangle_edges[3];
        size_t count = 0;
        bool is_frame = false;
        Edge current = edge;
        do
        {
            if (count < 3)
                triangle_edges[count] = current;
            if (subdivision.isFrameEdge(current))
                is_frame = true;
            const Edge opposite = QuadEdgeSubdivision::sym(current);
            if (!visited[Traversal::slot(opposite)])
                stack.push_back(opposite);
            visited[Traversal::slot(current)] = 1;
            ++count;
            current = subdivision.lNext(current);
        } while (current != edge && !visited[Traversal::slot(current)]);

        /// Every face is a triangle unless the predicates were not exact (see `TriangulationPredicates.h`).
        if (count != 3 || current != edge)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot triangulate: the coordinates are out of the range of exact arithmetic");

        if (is_frame && !include_frame)
            continue;
        f(triangle_edges);
    }
}

/// Calls `f(Edge)` for every edge of the triangulation, in the direction from its lower end to its higher end.
template <typename F>
void visitPrimaryEdges(const QuadEdgeSubdivision & subdivision, Traversal & traversal, F && f)
{
    traversal.start(subdivision);
    auto & visited = traversal.visited;
    auto & stack = traversal.stack;
    while (!stack.empty())
    {
        const Edge edge = stack.back();
        stack.pop_back();
        if (visited[Traversal::slot(edge)])
            continue;

        checkInterrupt();
        const Edge opposite = QuadEdgeSubdivision::sym(edge);
        if (!subdivision.isFrameEdge(edge))
        {
            /// The sites are numbered in the order of their coordinates.
            f(subdivision.orig(edge) <= subdivision.dest(edge) ? edge : opposite);
        }
        stack.push_back(subdivision.oNext(edge));
        stack.push_back(subdivision.oNext(opposite));
        visited[Traversal::slot(edge)] = 1;
        visited[Traversal::slot(opposite)] = 1;
    }
}

/// How many steps the walks from the frame may take in total (see `TriangulationQuadEdge.h`).
size_t frameWalkSteps(size_t site_count, size_t steps_per_site)
{
    /// No overflow: there are less than 2^28 sites.
    return steps_per_site == 0 ? 0 : std::min<size_t>(steps_per_site, 1ULL << 32) * (site_count + 64);
}

void delaunayImpl(const GeometryView & geometry, Float64 tolerance, Int64 flags, size_t frame_walk_steps_per_site, Geometry & result)
{
    if (flags == 2)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The TIN output of the Delaunay triangulation (flags = 2) is not supported");
    if (flags != 0 && flags != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid output type of the Delaunay triangulation: {} (0: polygons, 1: edges)", flags);

    result.clear(flags == 0 ? GeometryType::MultiPolygon : GeometryType::MultiLineString);

    Vector<Point> sites;
    collectSites(geometry, sites);
    if (sites.size() < 2)
        return;

    Box envelope = envelopeOfSites(sites);
    const int shift = moveSitesToUsualMagnitude(sites, envelope);
    const QuadEdgeSubdivision subdivision(
        sites,
        envelope,
        TopologyDetail::shiftLength(tolerance, shift),
        /* force_convex= */ true,
        frameWalkSteps(sites.size(), frame_walk_steps_per_site));
    Traversal traversal;

    if (flags == 0)
    {
        visitTriangles(subdivision, traversal, /* include_frame= */ false, [&](const Edge * triangle_edges)
        {
            for (size_t i = 0; i < 3; ++i)
                result.add(subdivision.point(subdivision.orig(triangle_edges[i])));
            result.add(subdivision.point(subdivision.orig(triangle_edges[0])));
            result.endPart();
            result.endPolygon();
        });
    }
    else
    {
        visitPrimaryEdges(subdivision, traversal, [&](Edge edge)
        {
            result.add(subdivision.point(subdivision.orig(edge)));
            result.add(subdivision.point(subdivision.dest(edge)));
            result.endPart();
        });
    }

    if (shift != 0) [[unlikely]]
        TopologyDetail::shiftPoints(result.points, -shift);
}


/// The sides of a box: 0: left (x = min), 1: right (x = max), 2: bottom (y = min), 3: top (y = max).
bool isInsideOfSide(const Point & p, int side, const Box & box)
{
    switch (side)
    {
        case 0: return p.x >= box.min_corner.x;
        case 1: return p.x <= box.max_corner.x;
        case 2: return p.y >= box.min_corner.y;
        default: return p.y <= box.max_corner.y;
    }
}

/// The point where the segment `a`-`b`, whose ends are on different sides of the line of a side of the box, crosses
/// that line. GEOS clips the Voronoi diagram by the overlay with the rectangle, and a crossing point of two segments
/// is calculated there in double-double arithmetic from the whole segments; the same is done here, so that
/// the point has the same last bits. A segment through a corner of the box crosses the side exactly in the corner.
Point crossSide(const Point & a, const Point & b, int side, const Box & box)
{
    Point q1 = box.min_corner;
    Point q2 = box.max_corner;
    switch (side)
    {
        case 0: q2.x = box.min_corner.x; break;
        case 1: q1.x = box.max_corner.x; break;
        case 2: q2.y = box.min_corner.y; break;
        default: q1.y = box.max_corner.y; break;
    }
    if (sideExact(a, b, q1) == 0)
        return q1;
    if (sideExact(a, b, q2) == 0)
        return q2;

    Point p = Detail::lineIntersection(a, b, q1, q2);
    /// The coordinate along the side is the calculated one; the other one is the one of the side
    /// (the calculation gives it too, up to its rounding). A segment parallel to an axis keeps its coordinate.
    if (side < 2)
    {
        p.x = q1.x;
        if (a.y == b.y)
            p.y = a.y;
    }
    else
    {
        p.y = q1.y;
        if (a.x == b.x)
            p.x = a.x;
    }
    if (!std::isfinite(p.x) || !std::isfinite(p.y))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Cannot build the Voronoi diagram: the coordinates are out of the range of exact arithmetic");
    return p;
}

/// Is the point where the line through `a` and `b` crosses the line of the vertical side `vertical_side` (0 or 1)
/// inside of the horizontal side `side` (2 or 3)? The answer is exact: it is the side of the corner relative to the
/// line, while the calculated crossing point is rounded and can be in the corner or beyond it when the line is not.
/// GEOS decides whether two segments cross with exact predicates too, so a Voronoi edge that passes a corner of the
/// rectangle at a distance below the rounding error crosses the same side of the rectangle here and there.
bool isCrossingInsideOfSide(const Point & a, const Point & b, int vertical_side, int side, const Box & box)
{
    const Point corner(vertical_side == 0 ? box.min_corner.x : box.max_corner.x, side == 2 ? box.min_corner.y : box.max_corner.y);
    /// The sign of the difference of the ordinates of the corner and of the crossing point.
    int sign = sideExact(a, b, corner);
    if (b.x < a.x)
        sign = -sign;
    return side == 2 ? sign <= 0 : sign >= 0;
}

/// The clipping of a convex ring by a rectangle (Sutherland-Hodgman), one side of the rectangle after another.
/// The rings are without the closing point.
struct RingClipper
{
    struct Vertex
    {
        Point point;
        /// The edge of the original ring that the edge from this vertex to the next one is a part of: the crossing
        /// points are calculated from the original edges, not from their parts whose ends are rounded. An edge that
        /// goes along a side of the box has no original edge (`source_a == source_b`): it is parallel to an axis,
        /// so its crossing points are exact anyway.
        Point source_a;
        Point source_b;
        /// If the vertex is the point where an original edge crosses a vertical side of the box: the edge and the side.
        Point line_a;
        Point line_b;
        int crossed_side = -1;
    };

    Vector<Vertex> ring;
    Vector<Vertex> buffer;

    static bool isInside(const Vertex & vertex, int side, const Box & box)
    {
        if (side >= 2 && vertex.crossed_side >= 0)
            return isCrossingInsideOfSide(vertex.line_a, vertex.line_b, vertex.crossed_side, side, box);
        return isInsideOfSide(vertex.point, side, box);
    }

    static void clipBySide(const Vector<Vertex> & in, int side, const Box & box, Vector<Vertex> & out)
    {
        out.clear();
        const size_t size = in.size();
        if (size == 0)
            return;
        const Vertex * previous = &in[size - 1];
        bool previous_inside = isInside(*previous, side, box);
        for (size_t i = 0; i < size; ++i)
        {
            const Vertex & current = in[i];
            const bool current_inside = isInside(current, side, box);
            if (current_inside != previous_inside)
            {
                Vertex crossing;
                const bool is_along_side = previous->source_a == previous->source_b;
                if (is_along_side)
                {
                    /// The corner.
                    crossing.point = crossSide(previous->point, current.point, side, box);
                }
                else
                {
                    crossing.point = crossSide(previous->source_a, previous->source_b, side, box);
                    if (side < 2)
                    {
                        crossing.line_a = previous->source_a;
                        crossing.line_b = previous->source_b;
                        crossing.crossed_side = side;
                    }
                }
                /// Where the ring leaves the box, its next edge goes along the side;
                /// where it comes in, the next edge is the rest of the same original edge.
                crossing.source_a = previous_inside ? crossing.point : previous->source_a;
                crossing.source_b = previous_inside ? crossing.point : previous->source_b;
                out.push_back(crossing);
            }
            if (current_inside)
                out.push_back(current);
            previous = &current;
            previous_inside = current_inside;
        }
    }

    /// Clips the ring `points` in place.
    void clip(Vector<Point> & points, const Box & box)
    {
        const size_t size = points.size();
        ring.clear();
        for (size_t i = 0; i < size; ++i)
        {
            Vertex vertex;
            vertex.point = points[i];
            vertex.source_a = points[i];
            vertex.source_b = points[i + 1 == size ? 0 : i + 1];
            ring.push_back(vertex);
        }

        clipBySide(ring, 0, box, buffer);
        clipBySide(buffer, 1, box, ring);
        clipBySide(ring, 2, box, buffer);
        clipBySide(buffer, 3, box, ring);

        points.clear();
        for (const Vertex & vertex : ring)
            points.push_back(vertex.point);
    }
};

/// Removes the repeated points of a ring (without the closing point), also across its end.
void removeRepeatedPoints(Vector<Point> & ring)
{
    size_t size = 0;
    for (size_t i = 0; i < ring.size(); ++i)
        if (size == 0 || !(ring[size - 1] == ring[i]))
        {
            ring[size] = ring[i];
            ++size;
        }
    while (size > 1 && ring[size - 1] == ring[0])
        --size;
    ring.resize(size);
}

/// The position of a point of the border of the box along the border, counterclockwise from the lower left corner,
/// as the side (0: bottom, 1: right, 2: top, 3: left) and the distance along it; -1 if the point is not on the border.
struct BorderPosition
{
    int side = -1;
    Float64 offset = 0;

    [[nodiscard]] bool isLess(const BorderPosition & other) const
    {
        return side < other.side || (side == other.side && offset < other.offset);
    }
};

BorderPosition borderPosition(const Point & p, const Box & box)
{
    if (p.y == box.min_corner.y && p.x < box.max_corner.x)
        return {0, p.x - box.min_corner.x};
    if (p.x == box.max_corner.x && p.y < box.max_corner.y)
        return {1, p.y - box.min_corner.y};
    if (p.y == box.max_corner.y && p.x > box.min_corner.x)
        return {2, box.max_corner.x - p.x};
    if (p.x == box.min_corner.x && p.y > box.min_corner.y)
        return {3, box.max_corner.y - p.y};
    return {};
}

bool isOnOneSide(const Point & a, const Point & b, const Box & box)
{
    return (a.x == b.x && (a.x == box.min_corner.x || a.x == box.max_corner.x))
        || (a.y == b.y && (a.y == box.min_corner.y || a.y == box.max_corner.y));
}

/// The first point of a clipped cell as PostGIS returns it. GEOS clips a cell by the overlay of the rectangle
/// (a counterclockwise ring from its lower left corner) and the cell, and the ring of the result starts with the first
/// piece of the border of the rectangle, in the order of that ring, that belongs to the cell, passed clockwise.
/// So: of the runs of the edges of the clipped cell that lie on the border, take the one with the lowest position
/// on the border (the run through the lower left corner, if there is one), and start the ring from its first point.
/// Returns the index of that point, or 0 if no edge is on the border.
size_t startOfClippedCell(const Vector<Point> & ring, const Box & box)
{
    const size_t size = ring.size();
    auto on_border = [&](size_t i) { return isOnOneSide(ring[i], ring[(i + 1) % size], box); };

    /// Find an edge that is not on the border, to begin the search of the runs after it.
    size_t begin = size;
    for (size_t i = 0; i < size; ++i)
    {
        if (!on_border(i))
        {
            begin = i + 1;
            break;
        }
    }
    if (begin == size)
        return 0;

    size_t best_start = size;
    BorderPosition best_position;
    size_t i = 0;
    while (i < size)
    {
        const size_t edge = (begin + i) % size;
        if (!on_border(edge))
        {
            ++i;
            continue;
        }

        /// A run of edges on the border from the point `edge`: it goes clockwise, so against the positions.
        const size_t run_start = edge;
        BorderPosition lowest = borderPosition(ring[edge], box);
        /// A run that starts in the lower left corner goes up the left side: it is the end of the border, not its start.
        if (lowest.side == 0 && lowest.offset == 0)
            lowest = {4, 0};
        bool passes_corner = false;
        while (i < size && on_border((begin + i) % size))
        {
            const size_t end_point = (begin + i + 1) % size;
            const BorderPosition position = borderPosition(ring[end_point], box);
            /// The position grows along the run only where the run passes the lower left corner.
            if (lowest.isLess(position) || (position.side == 0 && position.offset == 0))
                passes_corner = true;
            else
                lowest = position;
            ++i;
        }
        if (passes_corner)
            return run_start;
        if (best_start == size || lowest.isLess(best_position))
        {
            best_start = run_start;
            best_position = lowest;
        }
    }
    return best_start == size ? 0 : best_start;
}

/// Clips the segment by the box. Returns false if nothing is left.
bool clipSegment(Point & a, Point & b, const Box & box)
{
    /// The ends are moved to the sides one side after another; every crossing point is the one of the whole
    /// segment (see `crossSide`), and whether such a point is inside of the next sides is decided exactly
    /// (see `isCrossingInsideOfSide`).
    Point clipped_a = a;
    Point clipped_b = b;
    int crossed_side_a = -1;
    int crossed_side_b = -1;
    for (int side = 0; side < 4; ++side)
    {
        const bool a_inside = side >= 2 && crossed_side_a >= 0
            ? isCrossingInsideOfSide(a, b, crossed_side_a, side, box)
            : isInsideOfSide(clipped_a, side, box);
        const bool b_inside = side >= 2 && crossed_side_b >= 0
            ? isCrossingInsideOfSide(a, b, crossed_side_b, side, box)
            : isInsideOfSide(clipped_b, side, box);
        if (!a_inside && !b_inside)
            return false;
        if (a_inside && b_inside)
            continue;
        const Point crossing = crossSide(a, b, side, box);
        (a_inside ? clipped_b : clipped_a) = crossing;
        (a_inside ? crossed_side_b : crossed_side_a) = side < 2 ? side : -1;
    }
    a = clipped_a;
    b = clipped_b;
    return !(a == b);
}

/// The Voronoi edges as they are in the result of GEOS. It clips them by the overlay with the rectangle, and the lines
/// of the result of the overlay are the edges, but two edges that end in one point where no other edge ends are
/// one line there: it happens if a Voronoi vertex is on the border of the rectangle (the third edge is outside).
/// `segments` has two points per edge, in the order of the edges.
void writeMergedLines(const Vector<Point> & segments, const Box & box, Geometry & result)
{
    const size_t count = segments.size() / 2;

    /// Only an end on the border can be such a point: inside, three or more edges end in a Voronoi vertex.
    struct BorderEnd
    {
        Point point;
        UInt32 end; /// the index in `segments`
    };
    Vector<BorderEnd> border_ends;
    for (size_t i = 0; i < segments.size(); ++i)
    {
        checkInterruptAtStep(i);
        const Point & p = segments[i];
        if (p.x == box.min_corner.x || p.x == box.max_corner.x || p.y == box.min_corner.y || p.y == box.max_corner.y)
            border_ends.push_back(BorderEnd{p, static_cast<UInt32>(i)});
    }
    interruptibleSort(border_ends.begin(), border_ends.end(), [](const BorderEnd & lhs, const BorderEnd & rhs)
    {
        if (lhs.point.x != rhs.point.x)
            return lhs.point.x < rhs.point.x;
        if (lhs.point.y != rhs.point.y)
            return lhs.point.y < rhs.point.y;
        return lhs.end < rhs.end;
    });

    /// By end of a segment: the other end (of another segment) in the same point, if there are exactly two.
    static constexpr UInt32 none = static_cast<UInt32>(-1);
    Vector<UInt32> twin;
    for (size_t i = 0; i < border_ends.size();)
    {
        checkInterrupt();
        size_t j = i + 1;
        while (j < border_ends.size() && border_ends[j].point == border_ends[i].point)
            ++j;
        /// The two ends of one segment are not in one point: such segments are not kept.
        if (j - i == 2)
        {
            if (twin.empty())
                assignWithInterrupt(twin, segments.size(), none);
            twin[border_ends[i].end] = border_ends[i + 1].end;
            twin[border_ends[i + 1].end] = border_ends[i].end;
        }
        i = j;
    }

    if (twin.empty())
    {
        for (size_t i = 0; i < count; ++i)
        {
            checkInterruptAtStep(i);
            result.add(segments[2 * i]);
            result.add(segments[2 * i + 1]);
            result.endPart();
        }
        return;
    }

    /// As `LineBuilder` of JTS does when it merges lines: a line starts with the first edge, in one of its two
    /// directions, whose start is not such a point; it goes on through such points; and it is written from the start
    /// of that edge, or in reverse if the edge was taken backwards. What is left are closed chains.
    Vector<UInt8> is_written(count, 0);
    Vector<Point> line;
    auto write_from = [&](size_t start_end)
    {
        line.clear();
        line.push_back(segments[start_end]);
        size_t end = start_end;
        while (true)
        {
            is_written[end / 2] = 1;
            const size_t far_end = end ^ 1;
            line.push_back(segments[far_end]);
            const UInt32 next = twin[far_end];
            if (next == none || is_written[next / 2])
                break;
            end = next;
        }
        const bool is_forward = (start_end & 1) == 0;
        checkInterrupt(line.size());
        for (size_t i = 0; i < line.size(); ++i)
            result.add(line[is_forward ? i : line.size() - 1 - i]);
        result.endPart();
    };

    for (size_t end = 0; end < segments.size(); ++end)
    {
        checkInterruptAtStep(end);
        if (!is_written[end / 2] && twin[end] == none)
            write_from(end);
    }
    for (size_t end = 0; end < segments.size(); ++end)
    {
        checkInterruptAtStep(end);
        if (!is_written[end / 2])
            write_from(end);
    }
}

/// The largest `Float32` that is not above the value, and the smallest one that is not below it;
/// the largest finite `Float32` (with the sign of the value) if the value is beyond it.
Float64 roundDownToFloat32(Float64 value)
{
    constexpr Float32 limit = std::numeric_limits<Float32>::max();
    if (value >= static_cast<Float64>(limit))
        return static_cast<Float64>(limit);
    if (value <= -static_cast<Float64>(limit))
        return -static_cast<Float64>(limit);
    const Float32 rounded = static_cast<Float32>(value);
    if (static_cast<Float64>(rounded) <= value)
        return static_cast<Float64>(rounded);
    return static_cast<Float64>(std::nextafter(rounded, -limit));
}

Float64 roundUpToFloat32(Float64 value)
{
    return -roundDownToFloat32(-value);
}

void voronoiImpl(
    const GeometryView & geometry,
    Float64 tolerance,
    const GeometryView * extend_to,
    bool lines,
    size_t frame_walk_steps_per_site,
    Geometry & result)
{
    result.clear(lines ? GeometryType::MultiLineString : GeometryType::MultiPolygon);

    if (tolerance < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The tolerance of the Voronoi diagram must not be negative: {}", tolerance);
    if (extend_to && isEmpty(*extend_to))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot determine the envelope of an empty geometry to extend the Voronoi diagram to");

    Vector<Point> sites;
    collectSites(geometry, sites);
    if (sites.size() < 2)
        return;

    /// The rectangle of the diagram.
    Box box = envelopeOfSites(sites);
    const int shift = moveSitesToUsualMagnitude(sites, box);
    tolerance = TopologyDetail::shiftLength(tolerance, shift);
    const Float64 expand_by = std::max(box.max_corner.x - box.min_corner.x, box.max_corner.y - box.min_corner.y);
    box.min_corner.x -= expand_by;
    box.min_corner.y -= expand_by;
    box.max_corner.x += expand_by;
    box.max_corner.y += expand_by;
    if (extend_to)
    {
        /// PostGIS takes the bounding box of `extend_to` as it keeps the boxes of geometries: in `Float32`,
        /// rounded outwards (and not beyond the largest `Float32`).
        constexpr Float64 infinity = std::numeric_limits<Float64>::infinity();
        Box extent(Point(infinity, infinity), Point(-infinity, -infinity));
        for (const Part & part : extend_to->parts)
        {
            checkInterrupt();
            for (size_t i = 0; i < part.size; ++i)
            {
                checkInterruptAtStep(i);
                const Point & point = part.data[i];
                extent.min_corner.x = std::min(extent.min_corner.x, roundDownToFloat32(point.x));
                extent.min_corner.y = std::min(extent.min_corner.y, roundDownToFloat32(point.y));
                extent.max_corner.x = std::max(extent.max_corner.x, roundUpToFloat32(point.x));
                extent.max_corner.y = std::max(extent.max_corner.y, roundUpToFloat32(point.y));
            }
        }
        /// It is rounded as it is given, and moved with the sites after that.
        box.min_corner.x = std::min(box.min_corner.x, TopologyDetail::shiftCoordinate(extent.min_corner.x, shift));
        box.min_corner.y = std::min(box.min_corner.y, TopologyDetail::shiftCoordinate(extent.min_corner.y, shift));
        box.max_corner.x = std::max(box.max_corner.x, TopologyDetail::shiftCoordinate(extent.max_corner.x, shift));
        box.max_corner.y = std::max(box.max_corner.y, TopologyDetail::shiftCoordinate(extent.max_corner.y, shift));
    }

    QuadEdgeSubdivision subdivision(
        sites, box, tolerance, /* force_convex= */ false, frameWalkSteps(sites.size(), frame_walk_steps_per_site));
    Traversal traversal;

    /// The Voronoi vertices: the circumcentres of the triangles, the ones of the frame included.
    Vector<Point> centres;
    centres.reserve(2 * sites.size() + 8);
    visitTriangles(subdivision, traversal, /* include_frame= */ true, [&](const Edge * triangle_edges)
    {
        const UInt32 number = static_cast<UInt32>(centres.size());
        const Point centre = Detail::circumcentre(
            subdivision.point(subdivision.orig(triangle_edges[0])),
            subdivision.point(subdivision.orig(triangle_edges[1])),
            subdivision.point(subdivision.orig(triangle_edges[2])));
        /// A triangle of three points on one line can appear only if the predicates were not exact.
        if (!std::isfinite(centre.x) || !std::isfinite(centre.y))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Cannot build the Voronoi diagram: the coordinates are out of the range of exact arithmetic");
        centres.push_back(centre);
        for (size_t i = 0; i < 3; ++i)
            subdivision.setFace(triangle_edges[i], number);
    });

    Vector<UInt8> vertex_visited(subdivision.siteCount() + 3, 0);
    Vector<UInt8> quartet_emitted;
    if (lines)
        assignWithInterrupt(quartet_emitted, subdivision.quartetCount(), 0);

    Vector<Point> ring;
    RingClipper clipper;
    /// The Voronoi edges, two points per edge.
    Vector<Point> segments;

    auto emit_cell = [&](Edge start)
    {
        if (lines)
        {
            /// The edges of the cell, each one once for the two cells it separates, in the direction of the first of them.
            Edge edge = start;
            do
            {
                const Edge next = subdivision.oPrev(edge);
                Point a = centres[subdivision.face(edge)];
                Point b = centres[subdivision.face(next)];
                if (!quartet_emitted[edge / 4])
                {
                    quartet_emitted[edge / 4] = 1;
                    if (!(a == b) && clipSegment(a, b, box))
                    {
                        segments.push_back(a);
                        segments.push_back(b);
                    }
                }
                edge = next;
            } while (edge != start);
            return;
        }

        ring.clear();
        bool is_inside = true;
        Edge edge = start;
        do
        {
            const Point & centre = centres[subdivision.face(edge)];
            if (ring.empty() || !(ring.back() == centre))
            {
                ring.push_back(centre);
                is_inside &= coveredBy(centre, box);
            }
            edge = subdivision.oPrev(edge);
        } while (edge != start);

        size_t first = 0;
        if (!is_inside)
        {
            if (ring.size() > 1 && ring.back() == ring.front())
                ring.pop_back();
            clipper.clip(ring, box);
            removeRepeatedPoints(ring);
            if (ring.size() < 3)
                return;
            first = startOfClippedCell(ring, box);
        }
        else
        {
            if (ring.size() > 1 && ring.back() == ring.front())
                ring.pop_back();
            if (ring.size() < 3)
                return;
        }

        const size_t size = ring.size();
        for (size_t i = 0; i < size; ++i)
            result.add(ring[(first + i) % size]);
        result.add(ring[first]);
        result.endPart();
        result.endPolygon();
    };

    /// The cells in the order of the first edge of every site in the list of all edges.
    const size_t quartet_count = subdivision.quartetCount();
    for (size_t quartet = 0; quartet < quartet_count; ++quartet)
    {
        checkInterrupt();
        if (!subdivision.isAlive(quartet))
            continue;
        for (const Edge edge : {static_cast<Edge>(4 * quartet), static_cast<Edge>(4 * quartet + 2)})
        {
            const UInt32 vertex = subdivision.orig(edge);
            if (vertex_visited[vertex])
                continue;
            vertex_visited[vertex] = 1;
            if (!subdivision.isFrameVertex(vertex))
                emit_cell(edge);
        }
    }

    if (lines)
        writeMergedLines(segments, box, result);

    /// The rectangle of the diagram is larger than the envelope of the sites.
    if (shift != 0 && !TopologyDetail::shiftPointsOfLargerResult(result.points, -shift)) [[unlikely]]
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The Voronoi diagram has coordinates that are not finite");
}

/// Without a tolerance the triangulation does not depend on where the walks start, so they are the short ones.
size_t delaunayWalkSteps(Float64 tolerance)
{
    return tolerance > 0 ? Detail::default_frame_walk_steps_per_site : 0;
}

}

void delaunayTriangles(const GeometryView & geometry, Geometry & result)
{
    delaunayImpl(geometry, 0, 0, 0, result);
}

void delaunayTrianglesWithTolerance(const GeometryView & geometry, Float64 tolerance, Geometry & result)
{
    delaunayImpl(geometry, tolerance, 0, delaunayWalkSteps(tolerance), result);
}

void delaunayTrianglesWithFlags(const GeometryView & geometry, Float64 tolerance, Int64 flags, Geometry & result)
{
    delaunayImpl(geometry, tolerance, flags, delaunayWalkSteps(tolerance), result);
}

void voronoiPolygons(const GeometryView & geometry, Geometry & result)
{
    voronoiImpl(geometry, 0, nullptr, false, Detail::default_frame_walk_steps_per_site, result);
}

void voronoiPolygonsWithTolerance(const GeometryView & geometry, Float64 tolerance, Geometry & result)
{
    voronoiImpl(geometry, tolerance, nullptr, false, Detail::default_frame_walk_steps_per_site, result);
}

void voronoiPolygonsWithExtent(const GeometryView & geometry, Float64 tolerance, const GeometryView & extend_to, Geometry & result)
{
    voronoiImpl(geometry, tolerance, &extend_to, false, Detail::default_frame_walk_steps_per_site, result);
}

void voronoiLines(const GeometryView & geometry, Geometry & result)
{
    voronoiImpl(geometry, 0, nullptr, true, Detail::default_frame_walk_steps_per_site, result);
}

void voronoiLinesWithTolerance(const GeometryView & geometry, Float64 tolerance, Geometry & result)
{
    voronoiImpl(geometry, tolerance, nullptr, true, Detail::default_frame_walk_steps_per_site, result);
}

void voronoiLinesWithExtent(const GeometryView & geometry, Float64 tolerance, const GeometryView & extend_to, Geometry & result)
{
    voronoiImpl(geometry, tolerance, &extend_to, true, Detail::default_frame_walk_steps_per_site, result);
}

void delaunayTriangulation(const GeometryView & geometry, Float64 tolerance, DelaunayTriangulation & result)
{
    result.triangles.clear();
    result.neighbours.clear();
    collectSites(geometry, result.sites);
    if (result.sites.size() < 3)
        return;

    Box envelope = envelopeOfSites(result.sites);
    const int shift = moveSitesToUsualMagnitude(result.sites, envelope);
    QuadEdgeSubdivision subdivision(
        result.sites,
        envelope,
        TopologyDetail::shiftLength(tolerance, shift),
        /* force_convex= */ true,
        frameWalkSteps(result.sites.size(), delaunayWalkSteps(tolerance)));
    Traversal traversal;

    /// The triangles are numbered in the order of the traversal; the number is written to the three edges
    /// of the triangle, and the neighbour across an edge is then the number on the opposite edge.
    Vector<Edge> edges;
    UInt32 count = 0;
    visitTriangles(subdivision, traversal, /* include_frame= */ true, [&](const Edge * triangle_edges)
    {
        const bool is_frame = subdivision.isFrameEdge(triangle_edges[0]) || subdivision.isFrameEdge(triangle_edges[1])
            || subdivision.isFrameEdge(triangle_edges[2]);
        UInt32 number = DelaunayTriangulation::no_triangle;
        if (!is_frame)
        {
            number = count;
            ++count;
        }
        for (size_t i = 0; i < 3; ++i)
        {
            subdivision.setFace(triangle_edges[i], number);
            if (!is_frame)
            {
                result.triangles.push_back(subdivision.orig(triangle_edges[i]));
                edges.push_back(triangle_edges[i]);
            }
        }
    });
    result.neighbours.reserve(edges.size());
    for (const Edge edge : edges)
        result.neighbours.push_back(subdivision.face(QuadEdgeSubdivision::sym(edge)));

    if (shift != 0) [[unlikely]]
        TopologyDetail::shiftPoints(result.sites, -shift);
}

namespace Detail
{

void delaunayTrianglesWithWalk(
    const GeometryView & geometry, Float64 tolerance, Int64 flags, size_t frame_walk_steps_per_site, Geometry & result)
{
    delaunayImpl(geometry, tolerance, flags, frame_walk_steps_per_site, result);
}

void voronoiDiagramWithWalk(
    const GeometryView & geometry,
    Float64 tolerance,
    const GeometryView * extend_to,
    bool lines,
    size_t frame_walk_steps_per_site,
    Geometry & result)
{
    voronoiImpl(geometry, tolerance, extend_to, lines, frame_walk_steps_per_site, result);
}

}

}

}
