#include <Common/Geometry/TopologySplit.h>

#include <Common/Exception.h>
#include <Common/Geometry/Centroid.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/Noding.h>
#include <Common/Geometry/NodingIndex.h>
#include <Common/Geometry/Polygonize.h>
#include <Common/Geometry/TopologyGraph.h>
#include <Common/Geometry/TopologyScaling.h>

#include <algorithm>
#include <array>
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

using namespace TopologyDetail;

namespace
{

constexpr size_t npos = std::numeric_limits<size_t>::max();

/// The names that the messages of PostGIS have.
const char * nameOfType(GeometryType type)
{
    switch (type)
    {
        case GeometryType::Point:
            return "Point";
        case GeometryType::MultiPoint:
            return "MultiPoint";
        case GeometryType::LineString:
            return "LineString";
        case GeometryType::MultiLineString:
            return "MultiLineString";
        case GeometryType::Ring:
        case GeometryType::Polygon:
        case GeometryType::Box:
            return "Polygon";
        case GeometryType::MultiPolygon:
            return "MultiPolygon";
    }
    return "Geometry";
}

void checkFinite(const GeometryView & geometry)
{
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        for (size_t i = 0; i < part.size; ++i)
        {
            checkInterruptAtStep(i);
            if (!std::isfinite(part.data[i].x) || !std::isfinite(part.data[i].y))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The coordinates of a geometry must be finite numbers");
        }
    }
}

/// The pieces are written over the geometries that `result` already has, to keep their memory.
Geometry & nextPiece(Vector<Geometry> & result, size_t & count, GeometryType type)
{
    if (count == result.size())
    {
        growIfFullWithInterrupt(result);
        result.emplace_back();
    }
    Geometry & piece = result[count];
    ++count;
    piece.clear(type);
    return piece;
}

Box boxOf(PointsView points)
{
    Box box(points[0], points[0]);
    forEachWithInterrupt(points, [&](const Point & point)
    {
        box.min_corner.x = std::min(box.min_corner.x, point.x);
        box.min_corner.y = std::min(box.min_corner.y, point.y);
        box.max_corner.x = std::max(box.max_corner.x, point.x);
        box.max_corner.y = std::max(box.max_corner.y, point.y);
    });
    return box;
}

Box boxOf(const Point & a, const Point & b)
{
    return Box(Point(std::min(a.x, b.x), std::min(a.y, b.y)), Point(std::max(a.x, b.x), std::max(a.y, b.y)));
}

bool contains(const Box & box, const Point & point)
{
    return point.x >= box.min_corner.x && point.x <= box.max_corner.x && point.y >= box.min_corner.y && point.y <= box.max_corner.y;
}

/// The rings of an areal geometry as closed lines.
void makeBoundary(const GeometryView & areal, Geometry & lines)
{
    lines.clear(GeometryType::MultiLineString);
    for (const Part & part : areal.parts)
    {
        checkInterrupt();
        if (part.size == 0)
            continue;
        lines.add(part.points());
        if (!(part.data[0] == part.data[part.size - 1]))
            lines.add(part.data[0]);
        lines.endPart();
    }
}

/// Whether the distance from the point to the segment is zero, with the operations of the formula that PostGIS
/// calculates this distance with (each in double precision, without fused multiply-add), so that the points that
/// PostGIS takes as lying on a line are the same: it accepts some points that are next to the line only by the rounding
/// of the products, and the points that are exactly on it.
bool isOnSegment(const Point & point, const Point & a, const Point & b)
{
    const Float64 dx = b.x - a.x;
    const Float64 dy = b.y - a.y;
    const Float64 length2 = dx * dx + dy * dy;
    if (length2 == 0)
        return point == a;
    const Float64 r = ((point.x - a.x) * dx + (point.y - a.y) * dy) / length2;
    if (r < 0)
        return point == a;
    if (r > 1)
        return point == b;
    const Float64 s = ((a.y - point.y) * dx - (a.x - point.x) * dy) / length2;
    return std::abs(s) * std::sqrt(length2) == 0;
}

struct Projection
{
    Float64 distance2 = 0;
    /// The position of the nearest point of the segment, from 0 at its start to 1 at its end.
    Float64 t = 0;
};

Projection project(const Point & point, const Point & a, const Point & b)
{
    const Float64 dx = b.x - a.x;
    const Float64 dy = b.y - a.y;
    const Float64 length2 = dx * dx + dy * dy;
    Projection projection;
    if (length2 > 0)
        projection.t = std::clamp(((point.x - a.x) * dx + (point.y - a.y) * dy) / length2, 0.0, 1.0);
    const Float64 ex = point.x - (a.x + projection.t * dx);
    const Float64 ey = point.y - (a.y + projection.t * dy);
    projection.distance2 = ex * ex + ey * ey;
    return projection;
}

/// The point of the segment at the part `t` of its length, as `LinearLocation` of JTS calculates it.
Point pointAlong(const Point & a, const Point & b, Float64 t)
{
    return Point(a.x + t * (b.x - a.x), a.y + t * (b.y - a.y));
}

/// The quadrant of the direction of a segment, as `Quadrant` of JTS numbers it: the monotone chains of a noder
/// end where the quadrant changes.
int quadrantOf(const Point & from, const Point & to)
{
    if (to.x >= from.x)
        return to.y >= from.y ? 0 : 3;
    return to.y >= from.y ? 1 : 2;
}

bool isLess(const Point & a, const Point & b)
{
    if (a.x != b.x)
        return a.x < b.x;
    return a.y < b.y;
}

/// The area that a closed ring goes around, without a sign.
Float64 ringArea(PointsView ring)
{
    if (ring.size() < 3)
        return 0;
    /// The coordinates are taken relative to the first point, for a more precise sum.
    const Point & origin = ring[0];
    /// The terms are added in the order of the points.
    Float64 sum = 0;
    forEachIndexWithInterrupt(1, ring.size() - 1, [&](size_t i)
    {
        sum += (ring[i].x - origin.x) * (ring[i + 1].y - origin.y) - (ring[i + 1].x - origin.x) * (ring[i].y - origin.y);
    });
    return std::abs(sum) / 2;
}

/// The area of a polygon as PostGIS has it: the area of the first ring minus the areas of the other rings.
Float64 polygonArea(const Geometry & polygon)
{
    Float64 area = 0;
    for (size_t i = 0; i < polygon.partCount(); ++i)
    {
        checkInterrupt();
        area += i == 0 ? ringArea(polygon.part(i)) : -ringArea(polygon.part(i));
    }
    return area;
}

void appendDistinct(Geometry & line, const Point & point)
{
    if (line.points.empty() || !(line.points.back() == point))
        line.add(point);
}

/// A line cut by a point that is on it, as PostGIS does it: in the first segment that the point is on, not in the first
/// or the last point of the line; the halves are without repeated points.
bool splitByPoint(PointsView line, const Point & point, Geometry & first, Geometry & second)
{
    if (line.size() < 2)
        return false;

    /// Every point of a blade of many points goes through the piece that it is in the box of: the points of a piece
    /// are steps. A piece of millions of points is also looked at in its loops.
    checkInterrupt(line.size());
    size_t segment = npos;
    for (size_t i = 0; i + 1 < line.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (isOnSegment(point, line[i], line[i + 1]))
        {
            segment = i;
            break;
        }
    }
    /// A point at the start of a segment is at the end of the previous one, which is found first: so it is the start of the line.
    if (segment == npos || point == line[segment])
        return false;

    const size_t next = segment + 1;
    if (point == line[next])
    {
        bool is_end = true;
        for (size_t i = next + 1; i < line.size() && is_end; ++i)
        {
            checkInterruptAtStep(i);
            is_end = line[i] == point;
        }
        if (is_end)
            return false;
    }

    first.clear(GeometryType::LineString);
    for (size_t i = 0; i <= segment; ++i)
    {
        checkInterruptAtStep(i);
        appendDistinct(first, line[i]);
    }
    appendDistinct(first, point);

    second.clear(GeometryType::LineString);
    second.add(point);
    for (size_t i = next; i < line.size(); ++i)
    {
        checkInterruptAtStep(i);
        appendDistinct(second, line[i]);
    }
    return true;
}

/// Gives the points of a half to a piece of the result. A half that uses less than half of its buffer is copied
/// to a buffer of its size instead: a short piece must not keep the memory of a long one, in whatever order
/// the points cut the line (a line cut by its own points in reverse order would hold memory quadratic in its length).
void takeHalf(Vector<Point> & piece, Vector<Point> & half)
{
    if (half.size() * 2 >= half.capacity())
    {
        std::swap(piece, half);
        return;
    }
    Vector<Point> exact(half.begin(), half.end());
    std::swap(piece, exact);
}

/// A place where a point of the blade is on the line: on the segment that starts in the vertex `vertex` (the line is
/// taken without repeated points), `t` of its length away from the vertex; `t` is zero for the vertex itself.
struct Occurrence
{
    UInt32 vertex = 0;
    UInt32 point = 0;
    Float64 t = 0;
    /// The number of the place among all places in the order along the line; equal places have equal numbers.
    UInt32 rank = 0;
};

bool isBefore(const Occurrence & a, const Occurrence & b)
{
    if (a.vertex != b.vertex)
        return a.vertex < b.vertex;
    return a.t < b.t;
}

bool isSamePlace(const Occurrence & a, const Occurrence & b)
{
    return a.vertex == b.vertex && a.t == b.t;
}

/// The segments of a linear geometry with an index, to find the segment that covers a piece of the geometry.
struct SegmentIndex
{
    /// Two points per segment.
    Vector<Point> ends;
    Vector<Box> boxes;
    PackedBoxTree tree;

    void build(const GeometryView & geometry)
    {
        ends.clear();
        boxes.clear();
        for (const Part & part : geometry.parts)
        {
            checkInterrupt();
            for (size_t i = 1; i < part.size; ++i)
            {
                checkInterruptAtStep(i);
                if (part.data[i - 1] == part.data[i])
                    continue;
                /// A line of tens of millions of segments: these arrays are gigabytes.
                pushBackWithInterrupt(ends, part.data[i - 1]);
                pushBackWithInterrupt(ends, part.data[i]);
                pushBackWithInterrupt(boxes, boxOf(part.data[i - 1], part.data[i]));
            }
        }
        tree.build(boxes);
    }

    /// How the first of the segments that cover the piece `(from, to)` passes it: 1 for the same direction,
    /// -1 for the opposite one, 0 if there are no segments. A segment covers the piece if both points are on it
    /// within the tolerance (the points can be intersection points rounded to double precision).
    [[nodiscard]] int direction(const Point & from, const Point & to, Float64 tolerance) const
    {
        const Float64 tolerance2 = tolerance * tolerance;
        size_t first = npos;
        size_t nearest = npos;
        Float64 nearest_score = std::numeric_limits<Float64>::infinity();
        auto consider = [&](UInt32 id)
        {
            const Point & a = ends[2 * id];
            const Point & b = ends[2 * id + 1];
            const Float64 score = std::max(project(from, a, b).distance2, project(to, a, b).distance2);
            if (score <= tolerance2)
                first = std::min<size_t>(first, id);
            if (score < nearest_score || (score == nearest_score && id < nearest))
            {
                nearest = id;
                nearest_score = score;
            }
        };

        Box probe = boxOf(from, to);
        probe.min_corner.x -= tolerance;
        probe.min_corner.y -= tolerance;
        probe.max_corner.x += tolerance;
        probe.max_corner.y += tolerance;
        tree.query(probe, consider);
        /// The snapping of the overlay, which is its last resort, can move a piece away from its segment:
        /// then it is the nearest segment.
        if (nearest == npos)
        {
            checkInterrupt(boxes.size());
            for (size_t id = 0; id < boxes.size(); ++id)
            {
                checkInterruptAtStep(id);
                consider(static_cast<UInt32>(id));
            }
        }
        const size_t chosen = first != npos ? first : nearest;
        if (chosen == npos)
            return 0;

        const Point & a = ends[2 * chosen];
        const Point & b = ends[2 * chosen + 1];
        const Float64 dot = (to.x - from.x) * (b.x - a.x) + (to.y - from.y) * (b.y - a.y);
        if (dot > 0)
            return 1;
        return dot < 0 ? -1 : 0;
    }
};

/// The count of marked positions before a position, with marking, in logarithmic time (a binary indexed tree).
struct MarkCounter
{
    Vector<UInt32> sums;

    void reset(size_t size) { sums.assign(size, 0); }

    void mark(size_t position)
    {
        for (size_t i = position + 1; i <= sums.size(); i += i & (~i + 1))
            ++sums[i - 1];
    }

    /// The number of marked positions that are less than `position`.
    [[nodiscard]] UInt32 countBefore(size_t position) const
    {
        UInt32 count = 0;
        for (size_t i = position; i > 0; i -= i & (~i + 1))
            count += sums[i - 1];
        return count;
    }

    /// The marked position that has `index` marked positions before it; there must be one.
    [[nodiscard]] size_t find(UInt32 index) const
    {
        size_t position = 0;
        UInt32 remaining = index + 1;
        for (size_t step = std::bit_floor(sums.size()); step != 0; step >>= 1)
        {
            const size_t next = position + step;
            if (next <= sums.size() && sums[next - 1] < remaining)
            {
                position = next;
                remaining -= sums[next - 1];
            }
        }
        return position;
    }
};

}

struct TopologySplitter::Impl
{
    ShiftedGeometries shifted;

    /// The points where a line meets the blade, or the common paths of two geometries.
    Geometry crossing;
    Geometry blade_lines;
    Vector<Part> blade_parts;

    /// A line cut by points.
    Geometry first_half;
    Geometry second_half;
    Vector<Box> piece_boxes;

    /// A line cut by lines: the line without repeated points; the repetitions of the vertex `i` are the points
    /// `run_begin[i] .. run_begin[i + 1] - 1` of the line.
    Vector<Point> vertices;
    Vector<UInt32> run_begin;
    Vector<Box> boxes;
    PackedBoxTree tree;
    Vector<Occurrence> occurrences;
    Vector<UInt32> group_begin;
    Vector<UInt32> order;
    Vector<UInt8> is_cut;
    Vector<UInt8> decisions;
    MarkCounter cuts_before;
    /// For a line that crosses itself: an occurrence of every rank, and the points of the cuts by the rank.
    Vector<UInt32> rank_occurrence;
    Vector<Point> cut_points;
    /// For a line that does not cross itself: whether it is cut in a point, by the number of the point.
    Vector<UInt8> is_node;
    Vector<Point> blade_vertices;

    /// The points of the lines of the blade that have no length.
    Vector<Point> blade_points;
    Vector<Point> inside_points;

    /// A polygon cut by lines.
    Geometry boundary;
    Vector<Part> boundary_parts;
    SegmentLocator polygon_locator;
    Noder noder;
    SegmentStrings strings;
    SegmentStrings noded;
    SegmentStrings noded_again;
    Vector<UInt32> piece_order;
    Vector<UInt8> is_repeated;
    Geometry linework;
    Vector<Part> linework_parts;
    PolygonizeWorkspace polygonizer;
    Vector<Geometry> faces;
    Vector<Part> face_parts;

    SegmentIndex index_a;
    SegmentIndex index_b;

    void split(OverlayEngine & engine, const GeometryView & input, const GeometryView & blade, Vector<Geometry> & result, size_t & count);
    void splitLine(OverlayEngine & engine, PointsView line, const GeometryView & blade, Vector<Geometry> & result, size_t & count);
    void splitLineByPoints(PointsView line, const GeometryView & blade, Vector<Geometry> & result, size_t & count);
    void splitLineByLines(OverlayEngine & engine, PointsView line, const GeometryView & blade, Vector<Geometry> & result, size_t & count);
    void findOccurrences();
    bool hasInteriorIntersection(const GeometryView & blade);
    void markNodes(size_t point_count, const GeometryView & blade);
    void emitPiecesOfSimpleLine(PointsView line, Vector<Geometry> & result, size_t & count);
    void chooseCuts();
    void emitPiecesOfCrossingLine(Vector<Geometry> & result, size_t & count);
    void collectBladePoints(const GeometryView & blade);
    void addLinework(PointsView line, UInt32 tag);
    void nodeStrings();
    void makeLinework();
    void splitPolygon(std::span<const Part> rings, const GeometryView & blade, Vector<Geometry> & result, size_t & count);
    void sharedPaths(OverlayEngine & engine, const GeometryView & a, const GeometryView & b, Vector<Geometry> & result);

    [[nodiscard]] size_t runLength(size_t vertex) const { return run_begin[vertex + 1] - run_begin[vertex]; }
};

void TopologySplitter::Impl::split(
    OverlayEngine & engine, const GeometryView & input, const GeometryView & blade, Vector<Geometry> & result, size_t & count)
{
    switch (input.dimension)
    {
        case Dimension::Pointlike:
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Splitting of {} geometries is unsupported", nameOfType(input.type));
        case Dimension::Linear:
        {
            if (input.type == GeometryType::MultiLineString)
            {
                for (const Part & part : input.parts)
                {
                    checkInterrupt();
                    splitLine(engine, part.points(), blade, result, count);
                }
            }
            else
                splitLine(engine, input.parts.empty() ? PointsView() : input.parts[0].points(), blade, result, count);
            return;
        }
        case Dimension::Areal:
        {
            if (input.type != GeometryType::MultiPolygon)
            {
                splitPolygon(input.parts, blade, result, count);
                return;
            }
            size_t begin = 0;
            while (begin < input.parts.size())
            {
                checkInterrupt();
                size_t end = begin + 1;
                while (end < input.parts.size() && !input.parts[end].starts_polygon)
                    ++end;
                checkInterruptAfterPass(end - begin);
                splitPolygon(input.parts.subspan(begin, end - begin), blade, result, count);
                begin = end;
            }
            return;
        }
    }
}

void TopologySplitter::Impl::splitLine(
    OverlayEngine & engine, PointsView line, const GeometryView & blade, Vector<Geometry> & result, size_t & count)
{
    if (line.empty() || isEmpty(blade))
    {
        nextPiece(result, count, GeometryType::LineString).add(line);
        return;
    }
    if (blade.dimension == Dimension::Pointlike)
        splitLineByPoints(line, blade, result, count);
    else
        splitLineByLines(engine, line, blade, result, count);
}

void TopologySplitter::Impl::splitLineByPoints(PointsView line, const GeometryView & blade, Vector<Geometry> & result, size_t & count)
{
    if (blade.type == GeometryType::Point)
    {
        const Point * point = nullptr;
        for (const Part & part : blade.parts)
            if (part.size != 0 && !point)
                point = part.data;
        if (point && splitByPoint(line, *point, first_half, second_half))
        {
            std::swap(nextPiece(result, count, GeometryType::LineString).points, first_half.points);
            std::swap(nextPiece(result, count, GeometryType::LineString).points, second_half.points);
        }
        else
            nextPiece(result, count, GeometryType::LineString).add(line);
        return;
    }

    /// The pieces of this line are `result[base .. count - 1]`.
    const size_t base = count;
    nextPiece(result, count, GeometryType::LineString).add(line);
    piece_boxes.clear();
    piece_boxes.push_back(boxOf(line));

    for (const Part & part : blade.parts)
    {
        checkInterrupt();
        for (size_t i = 0; i < part.size; ++i)
        {
            const Point & point = part.data[i];
            /// A point is compared with the box of every piece, and every point that is on the line adds a piece.
            checkInterrupt(count - base);
            /// The pieces that the point makes are at the end of the list and are looked at too, as in PostGIS;
            /// the point is at the end of one of them and at the start of the other, so they are not cut again.
            for (size_t j = base; j < count; ++j)
            {
                checkInterruptAtStep(j - base);
                if (!contains(piece_boxes[j - base], point) || !splitByPoint(result[j].points, point, first_half, second_half))
                    continue;
                takeHalf(nextPiece(result, count, GeometryType::LineString).points, first_half.points);
                piece_boxes.push_back(boxOf(result[count - 1].points));
                takeHalf(nextPiece(result, count, GeometryType::LineString).points, second_half.points);
                piece_boxes.push_back(boxOf(result[count - 1].points));
                /// The second half takes the place of the piece.
                std::swap(result[j], result[count - 1]);
                std::swap(piece_boxes[j - base], piece_boxes.back());
                --count;
                piece_boxes.pop_back();
                /// The memory of the piece that was cut is where the next second half is made: if it stayed in the list,
                /// the next first half would take it, and every short piece would keep the memory of a long one
                /// (a line cut by its own points in order would hold memory quadratic in its length).
                std::swap(result[count].points, second_half.points);
            }
        }
    }
}

void TopologySplitter::Impl::splitLineByLines(
    OverlayEngine & engine, PointsView line, const GeometryView & blade, Vector<Geometry> & result, size_t & count)
{
    vertices.clear();
    run_begin.clear();
    for (size_t i = 0; i < line.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (vertices.empty() || !(line[i] == vertices.back()))
        {
            vertices.push_back(line[i]);
            run_begin.push_back(static_cast<UInt32>(i));
        }
    }
    run_begin.push_back(static_cast<UInt32>(line.size()));

    GeometryView blade_view = blade;
    if (blade.dimension == Dimension::Areal)
    {
        makeBoundary(blade, blade_lines);
        blade_view = blade_lines.view(blade_parts);
    }

    /// PostGIS cuts a line that does not cross itself with a noder, and another line by the places of the points
    /// along it: the results differ in the details that are described below.
    bool is_simple = true;
    crossing.clear(GeometryType::MultiPoint);
    occurrences.clear();
    if (vertices.size() >= 2)
    {
        const Part line_part{line.data(), line.size(), false};
        const GeometryView line_view{Dimension::Linear, std::span<const Part>(&line_part, 1), GeometryType::LineString};
        engine.overlay(line_view, blade_view, OverlayOperation::Intersection, 0, crossing);
        if (!crossing.empty() && crossing.type != GeometryType::Point && crossing.type != GeometryType::MultiPoint)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Splitter line has linear intersection with input");

        /// A line of the blade that has no length is not a line for the overlay, and cuts as its point, as in PostGIS.
        collectBladePoints(blade_view);
        for (const Point & point : blade_points)
        {
            checkInterrupt(crossing.points.size() + vertices.size());
            bool is_new = std::find(crossing.points.begin(), crossing.points.end(), point) == crossing.points.end();
            for (size_t i = 0; i + 1 < vertices.size() && is_new; ++i)
            {
                checkInterruptAtStep(i);
                if (isOnSegment(point, vertices[i], vertices[i + 1]))
                {
                    crossing.points.push_back(point);
                    is_new = false;
                }
            }
        }

        /// The line is simple if it meets itself nowhere, except that its ends can be one point. A line that goes
        /// to a point and back is correctly noded (its segments have common ends only), but it is not simple.
        strings.clear();
        strings.add(PointsView(vertices.data(), vertices.size()), 0);
        is_simple = noder.isNoded(strings) && !(vertices.size() == 3 && vertices[0] == vertices[2]);

        if (!crossing.points.empty())
            findOccurrences();
    }

    if (is_simple)
    {
        markNodes(line.size(), blade_view);
        emitPiecesOfSimpleLine(line, result, count);
    }
    else if (occurrences.empty())
    {
        /// PostGIS terminates abnormally here.
        nextPiece(result, count, GeometryType::LineString).add(line);
    }
    else
    {
        chooseCuts();
        emitPiecesOfCrossingLine(result, count);
    }
}

/// Finds the places of every point of `crossing` on the line: the occurrences of a point are together, in the order
/// along the line, and `group_begin` has the first one of every point.
void TopologySplitter::Impl::findOccurrences()
{
    Float64 magnitude = 0;
    const auto add_to_magnitude = [&](const Point & point)
    {
        magnitude = std::max({magnitude, std::abs(point.x), std::abs(point.y)});
    };
    forEachWithInterrupt(vertices, add_to_magnitude);
    forEachWithInterrupt(crossing.points, add_to_magnitude);
    /// An intersection point is within a unit of the last place of the magnitude from the segments it is on.
    const Float64 tolerance = magnitude * 0x1p-49;
    const Float64 tolerance2 = tolerance * tolerance;

    /// The boxes of the segments of a line of tens of millions of points are gigabytes: the array is filled
    /// in its place, in blocks.
    boxes.clear();
    const size_t segment_count = vertices.empty() ? 0 : vertices.size() - 1;
    resizeWithInterrupt(boxes, segment_count);
    Box * const box_data = boxes.data();
    const Point * const vertex_data = vertices.data();
    forEachIndexWithInterrupt(0, segment_count, [&](size_t i) { box_data[i] = boxOf(vertex_data[i], vertex_data[i + 1]); });
    tree.build(boxes);

    occurrences.clear();
    group_begin.clear();
    for (size_t number = 0; number < crossing.points.size(); ++number)
    {
        const Point & point = crossing.points[number];
        const size_t begin = occurrences.size();
        group_begin.push_back(static_cast<UInt32>(begin));

        const auto add = [&](size_t segment, Float64 t)
        {
            Occurrence occurrence;
            occurrence.point = static_cast<UInt32>(number);
            /// A point next to a vertex within the tolerance is the vertex.
            if (point == vertices[segment] || t <= 0)
                occurrence.vertex = static_cast<UInt32>(segment);
            else if (point == vertices[segment + 1] || t >= 1)
                occurrence.vertex = static_cast<UInt32>(segment + 1);
            else
            {
                occurrence.vertex = static_cast<UInt32>(segment);
                occurrence.t = t;
            }
            occurrences.push_back(occurrence);
        };

        /// A line and a blade of millions of points have millions of common points, and every one is a search.
        checkInterrupt();
        const Box probe(Point(point.x - tolerance, point.y - tolerance), Point(point.x + tolerance, point.y + tolerance));
        tree.query(probe, [&](UInt32 segment)
        {
            checkInterrupt();
            const Projection projection = project(point, vertices[segment], vertices[segment + 1]);
            if (projection.distance2 <= tolerance2)
                add(segment, projection.t);
        });

        if (occurrences.size() == begin)
        {
            /// The snapping of the overlay, which is its last resort, can move a point away from the line:
            /// then its place is the nearest one.
            checkInterrupt(vertices.size());
            size_t best = 0;
            Projection best_projection = project(point, vertices[0], vertices[1]);
            for (size_t segment = 1; segment + 1 < vertices.size(); ++segment)
            {
                checkInterruptAtStep(segment);
                const Projection projection = project(point, vertices[segment], vertices[segment + 1]);
                if (projection.distance2 < best_projection.distance2)
                {
                    best = segment;
                    best_projection = projection;
                }
            }
            add(best, best_projection.t);
        }

        /// The occurrences of a point that are equivalent are equal in every field, so any order of them will do.
        const auto group = occurrences.begin() + static_cast<std::ptrdiff_t>(begin);
        const size_t group_size = occurrences.size() - begin;
        interruptibleSort(group, occurrences.end(), isBefore);
        occurrences.erase(std::unique(group, occurrences.end(), isSamePlace), occurrences.end());
        checkInterruptAfterPass(group_size);
    }
    group_begin.push_back(static_cast<UInt32>(occurrences.size()));
}

/// Whether the noder of PostGIS has to work twice: it does if it finds a common point of two segments, of the line
/// and the blade or of the blade alone, that is not an end of both segments. It is known here that the blade does not
/// meet the line inside a segment of the line.
bool TopologySplitter::Impl::hasInteriorIntersection(const GeometryView & blade)
{
    if (!crossing.points.empty())
    {
        blade_vertices.clear();
        for (const Part & part : blade.parts)
        {
            checkInterrupt();
            appendWithInterrupt(blade_vertices, part.data, part.data + part.size);
        }
        /// Equivalent points are equal.
        interruptibleSort(blade_vertices.begin(), blade_vertices.end(), isLess);
        for (const Point & point : crossing.points)
        {
            checkInterrupt();
            if (!std::binary_search(blade_vertices.begin(), blade_vertices.end(), point, isLess))
                return true;
        }
    }

    /// The blade with itself: a new point inside a segment makes the count of the points grow more than the count of the lines.
    strings.clear();
    for (const Part & part : blade.parts)
    {
        checkInterrupt();
        strings.add(part.points(), 1);
    }
    if (strings.empty())
        return false;
    noder.node(strings, NodingOptions{}, noded);
    return noded.points.size() - noded.size() != strings.points.size() - strings.size();
}

/** Decides in which of its points a line that does not cross itself is cut (`is_node`), besides the points inside
  * its segments where the blade passes.
  *
  * Without repeated points these are the vertices that the blade passes through, and nothing else. The rest is about
  * the equal consecutive points of the line ("runs"), which PostGIS keeps in the pieces, and it reproduces what its noder
  * does with them (the noder is the one of JTS: `MCIndexNoder` with `IntersectionAdder`, `NodedSegmentString` and
  * `SegmentNodeList`; found by experiments with PostGIS). A segment of no length is a segment for it, so two segments
  * around a run are not adjacent, and their common point is an intersection, if the noder compares them at all:
  * it compares the segments of different monotone chains only, and a chain goes on while the quadrant of the direction
  * is the same. A run that is cut is cut in all its points: the pieces are the line up to the point, one piece of
  * no length, and the rest of the line.
  * - A run that the blade passes through is cut.
  * - A run inside the line is cut if the direction changes its quadrant there.
  * - The runs at the ends of a closed line are cut: its first and last segments are compared.
  * - A run of three and more points is cut in its inner points, which are the "collapsed" ones (equal to both
  *   their neighbours); and it is cut in all its points if the noder works twice (the pieces around an inner point
  *   are different lines for the second pass).
  */
void TopologySplitter::Impl::markNodes(size_t point_count, const GeometryView & blade)
{
    assignWithInterrupt(is_node, point_count, 0);
    const size_t last = vertices.size() - 1;
    /// The runs are parts of the line, so the numbers of their points count the steps over all of them.
    const auto mark_run = [&](size_t vertex)
    {
        for (size_t i = run_begin[vertex]; i < run_begin[vertex + 1]; ++i)
        {
            checkInterruptAtStep(i);
            is_node[i] = 1;
        }
    };

    bool has_crossing_inside = false;
    for (const Occurrence & occurrence : occurrences)
    {
        checkInterrupt();
        if (occurrence.t == 0)
            mark_run(occurrence.vertex);
        else
            has_crossing_inside = true;
    }

    const bool is_closed = last >= 1 && vertices[0] == vertices[last];
    bool has_long_run = false;
    for (size_t vertex = 0; vertex <= last; ++vertex)
    {
        checkInterruptAtStep(vertex);
        const size_t length = runLength(vertex);
        if (length < 2)
            continue;
        has_long_run = has_long_run || length >= 3;
        if (vertex == 0 || vertex == last)
        {
            if (is_closed)
                mark_run(vertex);
        }
        else if (quadrantOf(vertices[vertex - 1], vertices[vertex]) != quadrantOf(vertices[vertex], vertices[vertex + 1]))
            mark_run(vertex);
    }
    if (!has_long_run)
        return;

    const bool is_noded_twice = has_crossing_inside || hasInteriorIntersection(blade);
    for (size_t vertex = 0; vertex <= last; ++vertex)
    {
        checkInterruptAtStep(vertex);
        if (runLength(vertex) < 3)
            continue;
        if (is_noded_twice)
            mark_run(vertex);
        else
        {
            for (size_t i = run_begin[vertex] + 1; i + 1 < run_begin[vertex + 1]; ++i)
            {
                checkInterruptAtStep(i);
                is_node[i] = 1;
            }
        }
    }
}

/// The pieces of a line that does not cross itself: between the points of `is_node` and the points inside the segments
/// where the blade passes. Equal pieces of no length are returned once, as in PostGIS.
void TopologySplitter::Impl::emitPiecesOfSimpleLine(PointsView line, Vector<Geometry> & result, size_t & count)
{
    order.clear();
    for (size_t i = 0; i < occurrences.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (occurrences[i].t > 0)
            order.push_back(static_cast<UInt32>(i));
    }
    /// No two elements are equivalent.
    interruptibleSort(order.begin(), order.end(), [&](UInt32 a, UInt32 b)
    {
        if (isBefore(occurrences[a], occurrences[b]))
            return true;
        if (isBefore(occurrences[b], occurrences[a]))
            return false;
        return a < b;
    });

    const size_t last = vertices.size() - 1;
    const bool is_closed = last >= 1 && vertices[0] == vertices[last];
    /// The run of the last piece of no length, and whether there was such a piece of the first run.
    size_t zero_piece_vertex = npos;
    bool has_zero_piece_at_start = false;

    const auto end_piece = [&](size_t vertex)
    {
        const Geometry & piece = result[count - 1];
        if (piece.points.size() != 2 || !(piece.points[0] == piece.points[1]))
            return;
        const bool is_same_as_earlier = zero_piece_vertex == vertex || (is_closed && vertex == last && has_zero_piece_at_start);
        zero_piece_vertex = vertex;
        has_zero_piece_at_start = has_zero_piece_at_start || vertex == 0;
        if (is_same_as_earlier)
            --count;
    };
    const auto cut = [&](size_t vertex, const Point & point)
    {
        end_piece(vertex);
        nextPiece(result, count, GeometryType::LineString).add(point);
    };

    nextPiece(result, count, GeometryType::LineString);
    size_t next = 0;
    for (size_t vertex = 0; vertex <= last; ++vertex)
    {
        /// A piece is a geometry of its own: a cut is an allocation, and a run that is cut is cut in all its points.
        checkInterrupt(runLength(vertex));
        for (size_t i = run_begin[vertex]; i < run_begin[vertex + 1]; ++i)
        {
            checkInterruptAtStep(i);
            result[count - 1].add(line[i]);
            if (is_node[i] && i != 0 && i + 1 != line.size())
                cut(vertex, line[i]);
        }
        for (; next < order.size() && occurrences[order[next]].vertex == vertex; ++next)
        {
            checkInterrupt();
            const Occurrence & occurrence = occurrences[order[next]];
            if (next != 0 && isSamePlace(occurrences[order[next - 1]], occurrence))
                continue;
            const Point & point = crossing.points[occurrence.point];
            result[count - 1].add(point);
            cut(vertex, point);
        }
    }
    end_piece(last);
}

/// Decides which of the places a line that crosses itself is cut in (`is_cut` by the rank of a place).
///
/// PostGIS cuts with the points one by one, in the order of the intersection (from the last one to the first one along
/// the line): a point cuts every piece that it is on, in its first place in the piece, if this place is not an end
/// of the piece. So the first place of a point on the line is cut, unless it is an end of the line, and a later place
/// is cut only if the pieces are already separated between it and the previous place of the point.
/// (The place is the nearest one for PostGIS, and the pieces end in the calculated points: of two places of a point
/// it can take the later one, depending on the rounding.)
///
/// A cut inside a segment is in the projection of the point on the segment, and not in the point itself: PostGIS finds
/// the place of the point on the piece and calculates the point of this place (as `LinearLocation` of JTS). The segment
/// is the one of the piece, so it is between the earlier cuts of the segment of the line: the points differ in the last
/// digits, and `cut_points` gets what PostGIS has.
void TopologySplitter::Impl::chooseCuts()
{
    order.resize(occurrences.size());
    forEachIndexWithInterrupt(0, order.size(), [&](size_t i) { order[i] = static_cast<UInt32>(i); });
    /// No two elements are equivalent.
    interruptibleSort(order.begin(), order.end(), [&](UInt32 a, UInt32 b)
    {
        if (isBefore(occurrences[a], occurrences[b]))
            return true;
        if (isBefore(occurrences[b], occurrences[a]))
            return false;
        return a < b;
    });

    UInt32 rank_count = 0;
    rank_occurrence.clear();
    for (size_t i = 0; i < order.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (i != 0 && !isSamePlace(occurrences[order[i - 1]], occurrences[order[i]]))
            ++rank_count;
        occurrences[order[i]].rank = rank_count;
        if (rank_occurrence.size() == rank_count)
            rank_occurrence.push_back(order[i]);
    }
    ++rank_count;

    assignWithInterrupt(is_cut, rank_count, 0);
    cuts_before.reset(rank_count);
    resizeWithInterrupt(cut_points, rank_count);
    UInt32 cut_count = 0;

    /// The place of the last point is its first one if it is repeated: then it is not the end of the line.
    const UInt32 last_vertex = static_cast<UInt32>(vertices.size() - 1);
    const bool is_last_vertex_end = runLength(last_vertex) < 2;
    for (size_t group = 0; group + 1 < group_begin.size(); ++group)
    {
        const size_t begin = group_begin[group];
        const size_t end = group_begin[group + 1];
        checkInterrupt(1 + end - begin);
        decisions.clear();
        for (size_t i = begin; i < end; ++i)
        {
            checkInterruptAtStep(i);
            const Occurrence & occurrence = occurrences[i];
            const bool is_end_of_line
                = (occurrence.vertex == 0 && occurrence.t == 0) || (occurrence.vertex == last_vertex && is_last_vertex_end);
            bool decision = false;
            if (!is_end_of_line)
            {
                if (i == begin)
                    decision = true;
                else
                {
                    const UInt32 previous_rank = occurrences[i - 1].rank;
                    decision = cuts_before.countBefore(occurrence.rank) > cuts_before.countBefore(previous_rank + 1);
                }
            }
            decisions.push_back(static_cast<UInt8>(decision));
        }
        /// The cuts of a point do not count for the point itself: it is at the start of the pieces that it makes.
        for (size_t i = begin; i < end; ++i)
        {
            checkInterruptAtStep(i);
            const Occurrence & occurrence = occurrences[i];
            const UInt32 rank = occurrence.rank;
            if (!decisions[i - begin] || is_cut[rank])
                continue;

            Point cut_point = vertices[occurrence.vertex];
            if (occurrence.t > 0)
            {
                /// The part of the segment between the cuts that are already made.
                Point from = vertices[occurrence.vertex];
                Point to = vertices[occurrence.vertex + 1];
                const UInt32 cuts_before_rank = cuts_before.countBefore(rank);
                if (cuts_before_rank != 0)
                {
                    const size_t previous = cuts_before.find(cuts_before_rank - 1);
                    const Occurrence & other = occurrences[rank_occurrence[previous]];
                    if (other.vertex == occurrence.vertex && other.t > 0)
                        from = cut_points[previous];
                }
                if (cuts_before_rank != cut_count)
                {
                    const size_t following = cuts_before.find(cuts_before_rank);
                    if (occurrences[rank_occurrence[following]].vertex == occurrence.vertex)
                        to = cut_points[following];
                }
                const Float64 t = project(crossing.points[occurrence.point], from, to).t;
                /// The point is an end of the piece for PostGIS.
                if (!(t > 0 && t < 1))
                    continue;
                cut_point = pointAlong(from, to, t);
            }
            is_cut[rank] = 1;
            cuts_before.mark(rank);
            cut_points[rank] = cut_point;
            ++cut_count;
        }
    }
}

/// The pieces of a line that crosses itself, as PostGIS makes them: of the repetitions of a vertex that is cut
/// the first one ends a piece and all of them start the next piece.
void TopologySplitter::Impl::emitPiecesOfCrossingLine(Vector<Geometry> & result, size_t & count)
{
    /// A vertex is a step, and so is every repetition of a vertex that is repeated millions of times.
    const auto add_run = [&](Geometry & piece, size_t vertex)
    {
        checkInterrupt();
        for (size_t i = 0; i < runLength(vertex); ++i)
        {
            checkInterruptAtStep(i);
            piece.add(vertices[vertex]);
        }
    };

    add_run(nextPiece(result, count, GeometryType::LineString), 0);
    /// The last vertex that is in the pieces.
    size_t vertex = 0;
    UInt32 previous_rank = std::numeric_limits<UInt32>::max();
    for (const UInt32 index : order)
    {
        checkInterrupt();
        const Occurrence & occurrence = occurrences[index];
        if (!is_cut[occurrence.rank] || occurrence.rank == previous_rank)
            continue;
        previous_rank = occurrence.rank;

        const size_t middle_end = occurrence.t > 0 ? occurrence.vertex + 1 : occurrence.vertex;
        for (size_t i = vertex + 1; i < middle_end; ++i)
            add_run(result[count - 1], i);
        if (occurrence.t > 0)
        {
            const Point point = cut_points[occurrence.rank];
            result[count - 1].add(point);
            nextPiece(result, count, GeometryType::LineString).add(point);
        }
        else
        {
            result[count - 1].add(vertices[occurrence.vertex]);
            add_run(nextPiece(result, count, GeometryType::LineString), occurrence.vertex);
        }
        vertex = occurrence.vertex;
    }
    for (size_t i = vertex + 1; i < vertices.size(); ++i)
        add_run(result[count - 1], i);
}

/// The points of the lines of the blade that have no length.
void TopologySplitter::Impl::collectBladePoints(const GeometryView & blade)
{
    blade_points.clear();
    for (const Part & part : blade.parts)
    {
        checkInterrupt();
        bool is_point = part.size != 0;
        for (size_t i = 1; i < part.size && is_point; ++i)
        {
            checkInterruptAtStep(i);
            is_point = part.data[i] == part.data[0];
        }
        if (is_point)
            blade_points.push_back(part.data[0]);
    }
}

/// Adds a line to `strings`. The pieces of a line that PostGIS gives to the polygonization end also in a repeated point
/// of the line and in the points of the lines of the blade that have no length (they are the ends of segments of no
/// length for its noding), so the line is cut there, and such a point of the blade becomes a vertex of the line.
void TopologySplitter::Impl::addLinework(PointsView line, UInt32 tag)
{
    size_t start = strings.points.size();
    const auto add = [&](const Point & point) { strings.points.emplace_back(point.x + 0.0, point.y + 0.0); };
    const auto cut = [&](const Point & point)
    {
        strings.finish(start, tag);
        start = strings.points.size();
        add(point);
    };
    const auto is_blade_point = [&](const Point & point)
    {
        return std::find(blade_points.begin(), blade_points.end(), point) != blade_points.end();
    };

    for (size_t i = 0; i < line.size(); ++i)
    {
        /// Every segment is compared with every point of the blade.
        checkInterrupt(1 + blade_points.size());
        const Point & point = line[i];
        if (i == 0)
        {
            add(point);
            continue;
        }
        const Point & previous = line[i - 1];
        if (point == previous)
        {
            cut(point);
            continue;
        }
        if (!blade_points.empty())
        {
            /// The points of the blade inside the segment, from its start to its end.
            const size_t inside_begin = inside_points.size();
            for (size_t k = 0; k < blade_points.size(); ++k)
            {
                checkInterruptAtStep(k);
                const Point & candidate = blade_points[k];
                if (!(candidate == previous) && !(candidate == point) && isOnSegment(candidate, previous, point))
                    inside_points.push_back(candidate);
            }
            /// Different points can be at the same place of the segment, and their order is the one of this sort.
            const auto inside = inside_points.begin() + static_cast<std::ptrdiff_t>(inside_begin);
            std::sort(inside, inside_points.end(), [&](const Point & a, const Point & b)
            {
                return project(a, previous, point).t < project(b, previous, point).t;
            });
            checkInterruptAfterPass(inside_points.size() - inside_begin);
            for (size_t j = inside_begin; j < inside_points.size(); ++j)
            {
                checkInterruptAtStep(j - inside_begin);
                if (j != inside_begin && inside_points[j] == inside_points[j - 1])
                    continue;
                add(inside_points[j]);
                cut(inside_points[j]);
            }
            inside_points.resize(inside_begin);
        }
        add(point);
        if (i + 1 < line.size() && is_blade_point(point))
            cut(point);
    }
    strings.finish(start, tag);
}

/// Cuts the lines of `strings` at all their common points (`noded`), as `node` of `Noding.h` does it.
void TopologySplitter::Impl::nodeStrings()
{
    noder.node(strings, NodingOptions{}, noded);
    bool is_noded = noder.isNoded(noded);
    constexpr int max_iterations = 5;
    for (int i = 1; i < max_iterations && !is_noded; ++i)
    {
        noder.node(noded, NodingOptions{}, noded_again);
        const bool is_growing = noded_again.points.size() > 2 * noded.points.size();
        std::swap(noded, noded_again);
        if (is_growing)
            break;
        is_noded = noder.isNoded(noded);
    }
    if (!is_noded)
    {
        Float64 magnitude = 0;
        forEachWithInterrupt(strings.points, [&](const Point & point)
        {
            magnitude = std::max({magnitude, std::abs(point.x), std::abs(point.y)});
        });
        NodingOptions options;
        options.method = NodingMethod::SnapRounding;
        options.scale = safeGridScale(magnitude);
        noder.node(strings, options, noded);
    }
}

/// The pieces of `noded` as lines, in their order, without the pieces that repeat an earlier one in any direction:
/// a blade that goes along the boundary of the polygon must not double it.
void TopologySplitter::Impl::makeLinework()
{
    /// The points of a piece in the direction that makes the sequence the least one.
    const auto is_forward = [&](size_t piece)
    {
        const PointsView points = noded.string(piece);
        for (size_t i = 0, j = points.size() - 1; i < j; ++i, --j)
        {
            if (points[i].x != points[j].x)
                return points[i].x < points[j].x;
            if (points[i].y != points[j].y)
                return points[i].y < points[j].y;
        }
        return true;
    };
    /// Negative, zero or positive, as the pieces compare in these directions.
    const auto compare = [&](size_t a, size_t b)
    {
        const PointsView points_a = noded.string(a);
        const PointsView points_b = noded.string(b);
        if (points_a.size() != points_b.size())
            return points_a.size() < points_b.size() ? -1 : 1;
        const bool is_forward_a = is_forward(a);
        const bool is_forward_b = is_forward(b);
        const size_t size = points_a.size();
        for (size_t i = 0; i < size; ++i)
        {
            const Point & point_a = points_a[is_forward_a ? i : size - 1 - i];
            const Point & point_b = points_b[is_forward_b ? i : size - 1 - i];
            if (point_a.x != point_b.x)
                return point_a.x < point_b.x ? -1 : 1;
            if (point_a.y != point_b.y)
                return point_a.y < point_b.y ? -1 : 1;
        }
        return 0;
    };

    piece_order.resize(noded.size());
    forEachIndexWithInterrupt(0, piece_order.size(), [&](size_t i) { piece_order[i] = static_cast<UInt32>(i); });
    /// No two elements are equivalent.
    interruptibleSort(piece_order.begin(), piece_order.end(), [&](UInt32 a, UInt32 b)
    {
        const int comparison = compare(a, b);
        return comparison != 0 ? comparison < 0 : a < b;
    });
    assignWithInterrupt(is_repeated, noded.size(), 0);
    for (size_t i = 1; i < piece_order.size(); ++i)
    {
        checkInterrupt();
        if (compare(piece_order[i - 1], piece_order[i]) == 0)
            is_repeated[piece_order[i]] = 1;
    }

    linework.clear(GeometryType::MultiLineString);
    for (size_t i = 0; i < noded.size(); ++i)
    {
        checkInterrupt();
        if (!is_repeated[i])
            linework.addPart(noded.string(i));
    }
}

void TopologySplitter::Impl::splitPolygon(
    std::span<const Part> rings, const GeometryView & blade, Vector<Geometry> & result, size_t & count)
{
    if (blade.dimension != Dimension::Linear)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Splitting a Polygon by a {} is unsupported", nameOfType(blade.type));

    const GeometryView polygon{Dimension::Areal, rings, GeometryType::Polygon};
    if (isEmpty(polygon))
    {
        nextPiece(result, count, GeometryType::Polygon);
        return;
    }
    if (isEmpty(blade))
    {
        nextPiece(result, count, GeometryType::Polygon).assign(polygon);
        return;
    }

    /// The closed rings as lines.
    makeBoundary(polygon, boundary);
    const GeometryView boundary_view = boundary.view(boundary_parts);

    /// The linework is the pieces of the rings, in the order and in the direction of the rings, and then the pieces
    /// of the blade: the polygonization starts the rings of the faces by the order of the lines, and so PostGIS has it.
    collectBladePoints(blade);
    strings.clear();
    for (const Part & part : boundary_view.parts)
    {
        checkInterrupt();
        addLinework(part.points(), 0);
    }
    for (const Part & part : blade.parts)
    {
        checkInterrupt();
        addLinework(part.points(), 1);
    }
    nodeStrings();
    makeLinework();

    const std::array<GeometryView, 1> lines{linework.view(linework_parts)};
    polygonizer.polygonize(lines, faces);

    /// A face is a piece if a point inside of it is inside the polygon. It is decided exactly, by the parity
    /// of the crossings of a ray with the rings: a comparison with a tolerance takes a face that is thinner than
    /// the tolerance, or every face of a polygon with coordinates less than it, for a part of the boundary.
    polygon_locator.clear();
    polygon_locator.add(boundary_view);

    Float64 area_of_pieces = 0;
    for (Geometry & face : faces)
    {
        checkInterrupt(face.points.size());
        Point inside;
        if (!pointOnSurfaceOf(face.view(face_parts), inside) || polygon_locator.locateInArea(inside) != LocationInterior)
            continue;
        area_of_pieces += polygonArea(face);
        std::swap(nextPiece(result, count, GeometryType::Polygon), face);
    }

    /// The pieces of a valid polygon have its area. PostGIS checks it with this tolerance, and so finds most of
    /// the polygons that are not valid (rings that cross themselves or each other, a hole outside of its polygon),
    /// for which the faces inside the polygon are not what the polygon is.
    const Float64 area = polygonArea(boundary);
    constexpr Float64 tolerance = 1e-6;
    if (area > 0 && std::abs(area - area_of_pieces) > tolerance * area)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Splitting polygonal geometry failed to preserve area: the area of the polygon is {} and the area of its pieces is {}; "
            "the polygon is probably not valid",
            area, area_of_pieces);
}

void TopologySplitter::Impl::sharedPaths(
    OverlayEngine & engine, const GeometryView & a, const GeometryView & b, Vector<Geometry> & result)
{
    if (a.dimension != Dimension::Linear || b.dimension != Dimension::Linear)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Geometry is not lineal");

    result.resize(2);
    result[0].clear(GeometryType::MultiLineString);
    result[1].clear(GeometryType::MultiLineString);

    engine.overlay(a, b, OverlayOperation::Intersection, 0, crossing);
    if (crossing.empty() || (crossing.type != GeometryType::LineString && crossing.type != GeometryType::MultiLineString))
        return;

    index_a.build(a);
    index_b.build(b);
    Float64 magnitude = 0;
    forEachWithInterrupt(crossing.points, [&](const Point & point)
    {
        magnitude = std::max({magnitude, std::abs(point.x), std::abs(point.y)});
    });
    const Float64 tolerance = magnitude * 0x1p-49;

    for (size_t number = 0; number < crossing.partCount(); ++number)
    {
        checkInterrupt();
        const PointsView path = crossing.part(number);
        if (path.size() < 2)
            continue;
        /// A path stays as the intersection has it, which is the direction of the first geometry
        /// (of its first piece that is in the path).
        const bool is_forward_a = index_a.direction(path[0], path[1], tolerance) >= 0;
        const bool is_forward_b = index_b.direction(path[0], path[1], tolerance) >= 0;
        result[is_forward_a == is_forward_b ? 0 : 1].addPart(path);
    }
}

TopologySplitter::TopologySplitter() : impl(std::make_unique<Impl>())
{
}

TopologySplitter::~TopologySplitter() = default;

void TopologySplitter::split(OverlayEngine & engine, const GeometryView & input, const GeometryView & blade, Vector<Geometry> & result)
{
    checkFinite(input);
    checkFinite(blade);
    size_t count = 0;
    if (const int shift = extremeShift(std::max(magnitudeOf(input), magnitudeOf(blade))); shift != 0)
    {
        const std::array<GeometryView, 2> arguments{input, blade};
        impl->shifted.assign(arguments, shift);
        impl->split(engine, impl->shifted.views[0], impl->shifted.views[1], result, count);
        result.resize(count);
        for (Geometry & piece : result)
        {
            checkInterrupt();
            shiftPoints(piece.points, -shift);
        }
        return;
    }
    impl->split(engine, input, blade, result, count);
    result.resize(count);
}

void TopologySplitter::sharedPaths(OverlayEngine & engine, const GeometryView & a, const GeometryView & b, Vector<Geometry> & result)
{
    checkFinite(a);
    checkFinite(b);
    if (const int shift = extremeShift(std::max(magnitudeOf(a), magnitudeOf(b))); shift != 0)
    {
        const std::array<GeometryView, 2> arguments{a, b};
        impl->shifted.assign(arguments, shift);
        impl->sharedPaths(engine, impl->shifted.views[0], impl->shifted.views[1], result);
        for (Geometry & paths : result)
            shiftPoints(paths.points, -shift);
        return;
    }
    impl->sharedPaths(engine, a, b, result);
}

}

}
