#pragma once

#include <Common/Geometry/Math.h>
#include <Common/Geometry/PointInGeometry.h>
#include <Common/Geometry/Types.h>

/// Predicates of a box and an areal geometry in Cartesian coordinates, with the same answers as Boost.Geometry.
/// They are used to prune data by an index, where a wrong "do not intersect" loses rows, so the tolerance of every
/// comparison is kept as it is there.

namespace DB::Geo
{

namespace Detail
{

/// The positions, along one axis and relative to the first point of a segment, of the two sides of a box,
/// measured in the direction of the segment: the segment is inside the slab of the box on this axis
/// for the fractions `[ti_min / diff, ti_max / diff]` of its length.
inline void segmentBoxSlab(Float64 p0, Float64 p1, Float64 box_min, Float64 box_max, Float64 & ti_min, Float64 & ti_max, Float64 & diff)
{
    if (p1 >= p0)
    {
        diff = p1 - p0;
        ti_min = box_min - p0;
        ti_max = box_max - p0;
    }
    else
    {
        diff = p0 - p1;
        ti_min = p0 - box_max;
        ti_max = p0 - box_min;
    }
}

}

/// The segment and the box (with its border) have no common point.
/// The fractions of the segment that are inside the box are kept as numerator and denominator, without division.
inline bool disjointSegmentBox(const Point & p0, const Point & p1, const Box & box)
{
    Float64 t_min = 0;
    Float64 t_max = 0;
    Float64 diff = 0;
    Detail::segmentBoxSlab(p0.x, p1.x, box.min_corner.x, box.max_corner.x, t_min, t_max, diff);

    if (Math::equals(diff, 0.0))
    {
        /// The segment is vertical: it is inside the slab or outside it as a whole.
        if (Math::equals(t_min, 0.0))
            t_min = -1;
        if (Math::equals(t_max, 0.0))
            t_max = 1;

        if (Math::sign(t_min) * Math::sign(t_max) > 0)
            return true;
    }

    if (t_min > diff || t_max < 0)
        return true;

    Float64 t_min_denominator = diff;
    const Float64 t_max_denominator = diff;

    Float64 ti_min = 0;
    Float64 ti_max = 0;
    Detail::segmentBoxSlab(p0.y, p1.y, box.min_corner.y, box.max_corner.y, ti_min, ti_max, diff);

    if (Math::equals(diff, 0.0))
    {
        if ((Math::equals(t_min_denominator, 0.0) && t_min > ti_max)
            || (Math::equals(t_max_denominator, 0.0) && t_max < ti_min)
            || (Math::sign(ti_min) * Math::sign(ti_max) > 0))
            return true;
    }

    const Float64 t_min_x_diff = t_min * diff;
    const Float64 t_max_x_diff = t_max * diff;

    if (t_min_x_diff > ti_max * t_min_denominator || t_max_x_diff < ti_min * t_max_denominator)
        return true;

    if (ti_min * t_min_denominator > t_min_x_diff)
    {
        t_min = ti_min;
        t_min_denominator = diff;
    }
    /// This is the last axis: `t_max` is only compared with zero after it, so its denominator is not updated.
    if (ti_max * t_max_denominator < t_max_x_diff)
        t_max = ti_max;

    return t_min > t_min_denominator || t_max < 0;
}

/// The box and the areal geometry have a common point: a segment of a ring touches the box,
/// or the box is inside the geometry.
inline bool intersects(const Box & box, const GeometryView & areal)
{
    for (const Part & part : areal.parts)
    {
        /// A ring of one point is a segment of zero length.
        if (part.size == 1)
        {
            if (!disjointSegmentBox(part.data[0], part.data[0], box))
                return true;
            continue;
        }
        for (size_t i = 1; i < part.size; ++i)
            if (!disjointSegmentBox(part.data[i - 1], part.data[i], box))
                return true;
    }

    return pointInGeometry<Cartesian>(box.min_corner, areal) >= 0;
}

/// The same for a ring.
inline bool intersects(const Box & box, const Ring & ring)
{
    const Part part{ring.data(), ring.size(), true};
    return intersects(box, GeometryView{Dimension::Areal, std::span<const Part>(&part, 1), GeometryType::Ring});
}

}
