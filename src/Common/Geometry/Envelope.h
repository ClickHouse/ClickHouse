#pragma once

#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/Types.h>

#include <algorithm>
#include <limits>

/// Bounding boxes in Cartesian coordinates, calculated the way Boost.Geometry does: it matters for coordinates that are
/// NaN (a comparison with NaN is false, so a NaN is kept only if it is the first point) and for empty geometries.

namespace DB::Geo
{

/// The box that every point expands: its corners are swapped infinitely far apart.
/// It is the bounding box of a geometry without points.
inline Box inverseBox()
{
    const Float64 highest = std::numeric_limits<Float64>::max();
    return Box(Point(highest, highest), Point(-highest, -highest));
}

inline void expand(Box & box, const Point & point)
{
    /// The order of the arguments matters: the coordinate of the box is kept unless the one of the point is
    /// strictly less (greater), so a NaN and a zero of the other sign do not replace it.
    box.min_corner.x = std::min(box.min_corner.x, point.x);
    box.max_corner.x = std::max(box.max_corner.x, point.x);
    box.min_corner.y = std::min(box.min_corner.y, point.y);
    box.max_corner.y = std::max(box.max_corner.y, point.y);
}

inline void expand(Box & box, const Box & other)
{
    expand(box, other.min_corner);
    expand(box, other.max_corner);
}

/// The bounding box of a sequence of points.
inline Box envelope(PointsView points)
{
    if (points.empty())
        return inverseBox();

    Box box(points[0], points[0]);
    forEachIndexWithInterrupt(1, points.size(), [&](size_t i) { expand(box, points[i]); });
    return box;
}

/// The bounding box of a sequence of points read backwards. It differs from `envelope` only by which of the coordinates
/// that do not compare (a NaN, or zeros of different signs) is kept: the one that is read first.
inline Box envelopeReversed(PointsView points)
{
    if (points.empty())
        return inverseBox();

    Box box(points.back(), points.back());
    for (size_t i = points.size() - 1; i > 0; --i)
    {
        checkInterruptAtStep(i);
        expand(box, points[i - 1]);
    }
    return box;
}

/// The bounding box of a polygon: of its exterior ring, unless it is empty: then of the interior rings, read backwards.
inline Box envelope(const Polygon & polygon)
{
    if (!polygon.outer.empty())
        return envelope(PointsView(polygon.outer));

    bool initialized = false;
    Box box;
    for (const Ring & inner : polygon.inners)
    {
        if (inner.empty())
            continue;
        const Box inner_box = envelopeReversed(inner);
        if (initialized)
            expand(box, inner_box);
        else
        {
            box = inner_box;
            initialized = true;
        }
    }
    return initialized ? box : inverseBox();
}

/// The bounding box of a geometry.
/// Of a polygon only the exterior ring is taken, unless it is empty: then the interior rings are, read backwards.
inline Box envelope(const GeometryView & geometry)
{
    bool initialized = false;
    Box box;
    auto add = [&](const Box & part_box)
    {
        if (initialized)
            expand(box, part_box);
        else
        {
            box = part_box;
            initialized = true;
        }
    };

    const auto & parts = geometry.parts;
    if (geometry.dimension != Dimension::Areal)
    {
        for (const Part & part : parts)
        {
            checkInterrupt();
            if (part.size)
                add(envelope(part.points()));
        }
    }
    else
    {
        size_t begin = 0;
        while (begin < parts.size())
        {
            checkInterrupt();
            size_t end = begin + 1;
            while (end < parts.size() && !parts[end].starts_polygon)
                ++end;
            checkInterruptAfterPass(end - begin);

            /// A polygon without points does not take part.
            size_t point_count = 0;
            for (size_t i = begin; i < end; ++i)
                point_count += parts[i].size;

            if (point_count)
            {
                if (parts[begin].size)
                    add(envelope(parts[begin].points()));
                else
                {
                    bool holes_initialized = false;
                    Box holes_box;
                    for (size_t i = begin + 1; i < end; ++i)
                    {
                        if (!parts[i].size)
                            continue;
                        const Box hole_box = envelopeReversed(parts[i].points());
                        if (holes_initialized)
                            expand(holes_box, hole_box);
                        else
                        {
                            holes_box = hole_box;
                            holes_initialized = true;
                        }
                    }
                    add(holes_box);
                }
            }
            begin = end;
        }
    }

    return initialized ? box : inverseBox();
}

}
