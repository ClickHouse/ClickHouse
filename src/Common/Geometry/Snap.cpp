#include <Common/Geometry/Snap.h>

#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>

#include <algorithm>
#include <cmath>
#include <limits>

namespace DB::Geo
{

namespace
{

constexpr size_t no_index = std::numeric_limits<size_t>::max();

/// The arithmetic of the distances decides which of two equally close vertices or segments is taken,
/// so it is exactly the one of the reference implementation (it was found by experiments).

Float64 pointDistance(const Point & p, const Point & q)
{
    const Float64 dx = p.x - q.x;
    const Float64 dy = p.y - q.y;
    return std::sqrt(dx * dx + dy * dy);
}

/// The distance from a point to a segment, and the position of the closest point of the line of the segment
/// as a fraction of the segment: at most 0 if the start of the segment is the closest, at least 1 if its end is.
Float64 segmentDistance(const Point & p, const Point & a, const Point & b, Float64 & fraction)
{
    if (a == b)
    {
        fraction = 0;
        return pointDistance(p, a);
    }
    const Float64 dx = b.x - a.x;
    const Float64 dy = b.y - a.y;
    const Float64 squared_length = dx * dx + dy * dy;
    fraction = ((p.x - a.x) * dx + (p.y - a.y) * dy) / squared_length;
    if (fraction <= 0)
        return pointDistance(p, a);
    if (fraction >= 1)
        return pointDistance(p, b);
    const Float64 s = ((a.y - p.y) * dx - (a.x - p.x) * dy) / squared_length;
    return std::abs(s) * std::sqrt(squared_length);
}

/// The distance from a point to a box along the axis where it is larger: not greater than the distance
/// to anything inside the box.
Float64 axisDistance(const Point & p, const Point & min_corner, const Point & max_corner)
{
    const Float64 dx = std::max({min_corner.x - p.x, 0.0, p.x - max_corner.x});
    const Float64 dy = std::max({min_corner.y - p.y, 0.0, p.y - max_corner.y});
    return std::max(dx, dy);
}

/// A segment is skipped without calculating the distance if its bounding box is not closer than `limit`.
/// The reference implementation does that too, and it shows: the distance to a segment that is parallel
/// to an axis can be rounded to less than the exact distance to its box.
bool isBoxFar(const Point & p, const Point & a, const Point & b, Float64 limit)
{
    return axisDistance(p, Point(std::min(a.x, b.x), std::min(a.y, b.y)), Point(std::max(a.x, b.x), std::max(a.y, b.y))) >= limit;
}

/// Is the point closer to the second segment than to the first one? It is the search for the closest
/// of two segments, with the same rules as for all segments of a sequence: the first one wins if they are equally close.
/// The segments must be given in the direction of the sequence: the rounding of the distance depends on it,
/// and it decides when the segments are on one line.
bool isCloserToSecond(
    const Point & p, const Point & a1, const Point & b1, const Point & a2, const Point & b2, Float64 tolerance)
{
    Float64 limit = tolerance;
    Float64 fraction = 0;
    if (!isBoxFar(p, a1, b1, limit))
    {
        const Float64 distance = segmentDistance(p, a1, b1, fraction);
        if (!(distance >= limit))
        {
            if (distance == 0)
                return false;
            limit = distance;
        }
    }
    if (isBoxFar(p, a2, b2, limit))
        return false;
    return !(segmentDistance(p, a2, b2, fraction) >= limit);
}

class SequenceSnapper
{
public:
    SequenceSnapper(const Vector<Point> & snap_points_, Float64 tolerance_)
        : snap_points(snap_points_), tolerance(tolerance_)
    {
    }

    /// Snaps the sequence in place.
    void snap(Vector<Point> & points)
    {
        if (points.empty())
            return;

        /// The bounding box of the sequence, which only grows when vertices are moved or added: a snap point
        /// that is not closer to it than the tolerance changes nothing, and is skipped. This is only for speed.
        min_corner = points[0];
        max_corner = points[0];
        forEachWithInterrupt(points, [&](const Point & point) { extendBox(point); });

        const bool is_closed = points.size() > 1 && points.front() == points.back();
        snapVertices(points, is_closed);
        snapSegments(points, is_closed);
    }

private:
    void extendBox(const Point & point)
    {
        min_corner.x = std::min(min_corner.x, point.x);
        min_corner.y = std::min(min_corner.y, point.y);
        max_corner.x = std::max(max_corner.x, point.x);
        max_corner.y = std::max(max_corner.y, point.y);
    }

    [[nodiscard]] bool isFar(const Point & snap_point) const { return axisDistance(snap_point, min_corner, max_corner) >= tolerance; }

    void snapVertices(Vector<Point> & points, bool is_closed)
    {
        /// The end point of a closed sequence follows its first point.
        const size_t count = is_closed ? points.size() - 1 : points.size();
        /// Every sequence looks at every snap point, if only to find that it is far: the points of a multi-point
        /// are sequences, and there can be a million of them.
        checkInterrupt(snap_points.size());
        for (size_t snap_index = 0; snap_index < snap_points.size(); ++snap_index)
        {
            /// The snap points are counted above, but millions of them are a long loop by itself; so are the vertices.
            checkInterruptAtStep(snap_index);
            const Point & snap_point = snap_points[snap_index];
            if (isFar(snap_point))
                continue;

            /// Every snap point looks at every vertex: the time is the product of the two numbers.
            checkInterrupt(count);
            size_t closest = no_index;
            Float64 limit = tolerance;
            for (size_t i = 0; i < count; ++i)
            {
                checkInterruptAtStep(i);
                const Float64 distance = pointDistance(points[i], snap_point);
                if (distance >= limit)
                    continue;
                limit = distance;
                closest = i;
                if (distance == 0)
                    break;
            }
            if (closest == no_index || limit == 0)
                continue;

            points[closest] = snap_point;
            if (is_closed && closest == 0)
                points.back() = snap_point;
            extendBox(snap_point);
        }
    }

    void snapSegments(Vector<Point> & points, bool is_closed)
    {
        checkInterrupt(snap_points.size());
        for (size_t snap_index = 0; snap_index < snap_points.size(); ++snap_index)
        {
            checkInterruptAtStep(snap_index);
            const Point & snap_point = snap_points[snap_index];
            const size_t size = points.size();
            if (size < 2)
                break;
            if (isFar(snap_point))
                continue;

            checkInterrupt(size);
            size_t closest = no_index;
            Float64 closest_fraction = 0;
            Float64 limit = tolerance;
            bool is_vertex = false;
            for (size_t i = 0; i + 1 < size; ++i)
            {
                checkInterruptAtStep(i);
                const Point & a = points[i];
                const Point & b = points[i + 1];
                /// A snap point that is a vertex already is not added, wherever the vertex is...
                if (a == snap_point || b == snap_point)
                {
                    is_vertex = true;
                    break;
                }
                if (isBoxFar(snap_point, a, b, limit))
                    continue;
                Float64 fraction = 0;
                const Float64 distance = segmentDistance(snap_point, a, b, fraction);
                if (distance >= limit)
                    continue;
                limit = distance;
                closest = i;
                closest_fraction = fraction;
                /// ...unless it is exactly on a segment before this vertex.
                if (distance == 0)
                    break;
            }
            if (is_vertex || closest == no_index)
                continue;

            extendBox(snap_point);
            /// One point is added below. A sequence of tens of millions of points that has no memory for it
            /// moves to a new memory as a whole: that is done with looks at the query.
            growIfFullWithInterrupt(points);
            if (closest_fraction > 0 && closest_fraction < 1)
            {
                points.insert(points.begin() + closest + 1, snap_point);
                continue;
            }

            /// The closest point of the segment is its vertex: the snap point takes its place, and the vertex
            /// goes to the side where it is closer to the new segment.
            const size_t vertex_index = closest_fraction <= 0 ? closest : closest + 1;
            const Point vertex = points[vertex_index];
            if (is_closed && (vertex_index == 0 || vertex_index == size - 1))
            {
                /// The first point of a ring: the segments around it are the first one and the last one.
                const bool is_closer_to_last
                    = isCloserToSecond(vertex, snap_point, points[1], points[size - 2], snap_point, tolerance);
                points.front() = snap_point;
                points.back() = snap_point;
                points.insert(points.begin() + (is_closer_to_last ? size - 1 : 1), vertex);
            }
            else if (vertex_index == 0)
            {
                points.insert(points.begin(), snap_point);
            }
            else if (vertex_index == size - 1)
            {
                points.push_back(snap_point);
            }
            else
            {
                const bool is_closer_to_next = isCloserToSecond(
                    vertex, points[vertex_index - 1], snap_point, snap_point, points[vertex_index + 1], tolerance);
                points[vertex_index] = snap_point;
                points.insert(points.begin() + (is_closer_to_next ? vertex_index + 1 : vertex_index), vertex);
            }
        }
    }

    const Vector<Point> & snap_points;
    const Float64 tolerance;
    Point min_corner;
    Point max_corner;
};

/// The distinct points of a geometry in the order of their first occurrence.
void collectDistinctPoints(const GeometryView & geometry, Vector<Point> & distinct)
{
    Vector<Point> points;
    points.reserve(pointCount(geometry));
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        appendWithInterrupt(points, part.data, part.data + part.size);
    }

    Vector<size_t> order(points.size());
    forEachIndexWithInterrupt(0, order.size(), [&](size_t i) { order[i] = i; });
    /// No two elements are equivalent.
    interruptibleSort(order.begin(), order.end(), [&](size_t a, size_t b)
    {
        const Point & p = points[a];
        const Point & q = points[b];
        if (p.x != q.x)
            return p.x < q.x;
        if (p.y != q.y)
            return p.y < q.y;
        return a < b;
    });

    Vector<UInt8> is_first(points.size(), 0);
    for (size_t i = 0; i < order.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (i == 0 || !(points[order[i]] == points[order[i - 1]]))
            is_first[order[i]] = 1;
    }

    distinct.clear();
    for (size_t i = 0; i < points.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (is_first[i])
            distinct.push_back(points[i]);
    }
}

}

void snap(const GeometryView & input, const GeometryView & reference, Float64 tolerance, Geometry & result)
{
    if (isEmpty(input))
    {
        result.assign(input);
        result.ringToPolygon();
        return;
    }

    Vector<Point> snap_points;
    collectDistinctPoints(reference, snap_points);
    SequenceSnapper snapper(snap_points, tolerance);

    Vector<Point> sequence;
    auto append_snapped = [&](PointsView points)
    {
        sequence.clear();
        sequence.reserve(points.size());
        appendWithInterrupt(sequence, points.data(), points.data() + points.size());
        snapper.snap(sequence);
        result.add(PointsView(sequence.data(), sequence.size()));
    };

    switch (input.type)
    {
        case GeometryType::Point:
        case GeometryType::MultiPoint:
            /// Every point is a sequence of its own.
            result.clear(GeometryType::MultiPoint);
            for (const Part & part : input.parts)
            {
                checkInterrupt();
                for (size_t i = 0; i < part.size; ++i)
                {
                    /// Without snap points a point is not a step of anything else.
                    checkInterruptAtStep(i);
                    append_snapped(PointsView(part.data + i, 1));
                }
            }
            if (input.type == GeometryType::Point)
                result.type = GeometryType::Point;
            break;

        case GeometryType::LineString:
            result.clear(GeometryType::LineString);
            for (const Part & part : input.parts)
                append_snapped(part.points());
            break;

        case GeometryType::MultiLineString:
            result.clear(GeometryType::MultiLineString);
            for (const Part & part : input.parts)
            {
                checkInterrupt();
                if (part.size == 0)
                    continue;
                append_snapped(part.points());
                result.endPart();
            }
            break;

        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon:
            result.clear(GeometryType::Polygon);
            for (const Part & part : input.parts)
            {
                checkInterrupt();
                if (part.size == 0)
                    continue;
                append_snapped(part.points());
                result.endPart();
            }
            break;

        case GeometryType::MultiPolygon:
        {
            result.clear(GeometryType::MultiPolygon);
            bool is_polygon_open = false;
            for (const Part & part : input.parts)
            {
                checkInterrupt();
                if (part.starts_polygon && is_polygon_open)
                {
                    result.endPolygon();
                    is_polygon_open = false;
                }
                if (part.size == 0)
                    continue;
                append_snapped(part.points());
                result.endPart();
                is_polygon_open = true;
            }
            if (is_polygon_open)
                result.endPolygon();
            break;
        }
    }

    /// A multi-geometry of one element is returned as the element.
    result.unwrapSingle();
}

}
