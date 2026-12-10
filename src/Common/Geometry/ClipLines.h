#pragma once

#include <Common/Geometry/Side.h>
#include <Common/Geometry/Types.h>

#include <algorithm>

namespace DB::Geo
{

namespace Detail
{

/// One side of the box in the Liang-Barsky algorithm: narrows the visible part `[t1, t2]` of the segment.
/// Returns false if nothing of the segment is visible.
/// The order of the arguments of `std::max` and `std::min` matters: a bound is replaced only by a value
/// that is strictly greater (less), so it is kept if the other one is equal to it or is NaN.
inline bool clipByEdge(Float64 p, Float64 q, Float64 & t1, Float64 & t2)
{
    if (p < 0)
    {
        const Float64 r = q / p;
        if (r > t2)
            return false;
        t1 = std::max(t1, r);
    }
    else if (p > 0)
    {
        const Float64 r = q / p;
        if (r < t1)
            return false;
        t2 = std::min(t2, r);
    }
    else if (q < 0)
        return false;
    return true;
}

/// Clips the segment from `p1` to `p2` by the box, in place. Returns false if it is outside.
/// `clipped1` and `clipped2` say which of the ends were moved.
inline bool clipSegment(const Box & box, Point & p1, Point & p2, bool & clipped1, bool & clipped2)
{
    Float64 t1 = 0;
    Float64 t2 = 1;

    const Float64 dx = p2.x - p1.x;
    const Float64 dy = p2.y - p1.y;

    if (clipByEdge(-dx, p1.x - box.min_corner.x, t1, t2)
        && clipByEdge(dx, box.max_corner.x - p1.x, t1, t2)
        && clipByEdge(-dy, p1.y - box.min_corner.y, t1, t2)
        && clipByEdge(dy, box.max_corner.y - p1.y, t1, t2))
    {
        clipped1 = t1 > 0;
        clipped2 = t2 < 1;

        if (clipped2)
        {
            p2.x = p1.x + t2 * dx;
            p2.y = p1.y + t2 * dy;
        }
        if (clipped1)
        {
            p1.x = p1.x + t1 * dx;
            p1.y = p1.y + t1 * dy;
        }
        /// The rounding errors of a long segment can put an end outside the box, even one that `t` does not move.
        for (Point * p : {&p1, &p2})
        {
            p->x = std::clamp(p->x, box.min_corner.x, box.max_corner.x);
            p->y = std::clamp(p->y, box.min_corner.y, box.max_corner.y);
        }
        return true;
    }
    return false;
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
    auto finish_line = [&]
    {
        if (current_size())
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
