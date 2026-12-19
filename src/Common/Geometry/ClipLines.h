#pragma once

#include <Common/Geometry/Side.h>
#include <Common/Geometry/Types.h>

#include <algorithm>

namespace DB::Geo
{

namespace Detail
{

/// One side of the box in the Liang-Barsky algorithm: narrows the visible part `[t1, t2]` of the segment, and remembers
/// the side that limits each end. Returns false if nothing of the segment is visible.
/// A bound is replaced only by a value that is strictly greater (less), so it is kept if the value is equal or NaN.
inline bool clipByEdge(Float64 p, Float64 q, int edge, Float64 & t1, Float64 & t2, int & edge1, int & edge2)
{
    if (p < 0)
    {
        const Float64 r = q / p;
        if (r > t2)
            return false;
        if (r > t1)
        {
            t1 = r;
            edge1 = edge;
        }
    }
    else if (p > 0)
    {
        const Float64 r = q / p;
        if (r < t1)
            return false;
        if (r < t2)
        {
            t2 = r;
            edge2 = edge;
        }
    }
    else if (q < 0)
        return false;
    return true;
}

/// Clips the segment from `p1` to `p2` by the box, in place. Returns false if it is outside.
/// `clipped1` and `clipped2` say which of the ends were moved.
inline bool clipSegment(const Box & box, Point & p1, Point & p2, bool & clipped1, bool & clipped2)
{
    /// Far from the box, the rounding errors of `t` are larger than a pixel: the ends on one side are rejected exactly.
    if ((p1.x < box.min_corner.x && p2.x < box.min_corner.x) || (p1.x > box.max_corner.x && p2.x > box.max_corner.x)
        || (p1.y < box.min_corner.y && p2.y < box.min_corner.y) || (p1.y > box.max_corner.y && p2.y > box.max_corner.y))
        return false;

    Float64 t1 = 0;
    Float64 t2 = 1;
    int edge1 = -1;
    int edge2 = -1;

    const Float64 dx = p2.x - p1.x;
    const Float64 dy = p2.y - p1.y;

    if (!clipByEdge(-dx, p1.x - box.min_corner.x, 0, t1, t2, edge1, edge2)
        || !clipByEdge(dx, box.max_corner.x - p1.x, 1, t1, t2, edge1, edge2)
        || !clipByEdge(-dy, p1.y - box.min_corner.y, 2, t1, t2, edge1, edge2)
        || !clipByEdge(dy, box.max_corner.y - p1.y, 3, t1, t2, edge1, edge2))
        return false;

    clipped1 = t1 > 0;
    clipped2 = t2 < 1;

    /// A moved end is on the side that limits it.
    auto move_to = [&](Point & p, Float64 t, int edge)
    {
        p = Point(p1.x + t * dx, p1.y + t * dy);
        if (edge == 0 || edge == 1)
            p.x = edge == 0 ? box.min_corner.x : box.max_corner.x;
        else
            p.y = edge == 2 ? box.min_corner.y : box.max_corner.y;
    };
    if (clipped2)
        move_to(p2, t2, edge2);
    if (clipped1)
        move_to(p1, t1, edge1);
    /// The rounding errors of a long segment can put an end outside the box, even one that `t` does not move.
    for (Point * p : {&p1, &p2})
    {
        p->x = std::clamp(p->x, box.min_corner.x, box.max_corner.x);
        p->y = std::clamp(p->y, box.min_corner.y, box.max_corner.y);
    }
    return true;
}

}

/// The parts of lines that are inside a box (the Liang-Barsky algorithm), in Cartesian coordinates.
/// A line that leaves the box and comes back gives several lines. The result replaces the content of `result`.
/// The same lines as `boost::geometry::intersection` of a multi-linestring and a box gives.
inline void clipLinesByBox(const GeometryView & lines, const Box & box, FlatMultiLineString & result)
{
    result.clear();

    /// The line that is being collected: the points after the end of the last finished line.
    auto current_size = [&] { return result.points.size() - (result.line_ends.empty() ? 0 : result.line_ends.back()); };
    /// A line needs two points: a line that only touches the box is dropped.
    auto finish_line = [&]
    {
        if (current_size() == 1)
            result.points.pop_back();
        else if (current_size())
            result.line_ends.push_back(result.points.size());
    };

    for (const Part & part : lines.parts)
    {
        for (size_t i = 1; i < part.size; ++i)
        {
            Point p1 = part.data[i - 1];
            Point p2 = part.data[i];
            bool clipped1 = false;
            bool clipped2 = false;

            if (!Detail::clipSegment(box, p1, p2, clipped1, clipped2))
            {
                finish_line();
                continue;
            }

            if (clipped1)
                finish_line();
            if (current_size() == 0)
                result.points.push_back(p1);
            if (!PointEquals<Cartesian>::apply(result.points.back(), p2))
                result.points.push_back(p2);
            if (clipped2)
                finish_line();
        }
        finish_line();
    }
}

inline MultiLineString clipLinesByBox(const MultiLineString & lines, const Box & box)
{
    GeometryParts parts(lines);
    FlatMultiLineString result;
    clipLinesByBox(parts.view(), box, result);
    return toMultiLineString(result);
}

}
