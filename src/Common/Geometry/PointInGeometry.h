#pragma once

#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/Types.h>

#include <limits>

/** The position of a point relative to a ring, a polygon or several polygons: inside, on the boundary or outside.
  *
  * The answers are the ones of Boost.Geometry (the winding strategy of `within` and `covered_by`) for every input,
  * including points that are on the boundary only within the tolerance of its comparisons, and rings that are not valid:
  * the overlay of polygons decides with this predicate which rings take part in the result, so its results
  * depend on every answer.
  */

namespace DB::Geo
{

/// `PointInRing<CS>::apply(point, ring)`: 1 if the point is inside the ring, 0 if it is on the ring, -1 if it is outside.
/// The ring is a sequence of points whose last point repeats the first one; its orientation does not matter.
/// A ring of less than 4 points has no inside and no boundary: the answer is -1.
///
/// `PointInRing<CS>::Bounds` is what `bounds` remembers about a ring to answer faster for many points:
/// `certainlyOutside(bounds, point)` is true only if `apply` returns -1 for the point, and costs nothing.
template <typename CS>
struct PointInRing;

template <>
struct PointInRing<Cartesian>
{
    static int apply(const Point & point, PointsView ring);

    /// The range of `x` of the points of the ring.
    struct Bounds
    {
        Float64 min_x = std::numeric_limits<Float64>::infinity();
        Float64 max_x = -std::numeric_limits<Float64>::infinity();
    };

    static Bounds bounds(PointsView ring);
    static bool certainlyOutside(const Bounds & bounds, const Point & point);
};


namespace Detail
{

/// The polygons are rings `0 .. ring_count - 1`: `isExterior(i)` tells that a polygon starts with the ring `i`,
/// the rings after it are its holes; `pointInRing(i)` is the position of the point relative to the ring `i`.
template <typename IsExterior, typename PointInRingAt>
int pointInPolygons(size_t ring_count, IsExterior && is_exterior, PointInRingAt && point_in_ring)
{
    size_t position = 0;
    while (position < ring_count)
    {
        int code = point_in_ring(position);
        ++position;

        /// Inside the exterior ring: a hole that has the point inside or on its boundary decides for the polygon.
        bool decided = code != 1;
        for (; position < ring_count && !is_exterior(position); ++position)
        {
            if (decided)
                continue;
            int hole_code = point_in_ring(position);
            if (hole_code != -1)
            {
                code = -hole_code;
                decided = true;
            }
        }

        /// The first polygon that has the point inside or on its boundary decides for all polygons,
        /// even if the point is inside one of the next polygons (it can be so only if the polygons overlap).
        if (code >= 0)
            return code;
    }
    return -1;
}

}

/// The position of a point relative to polygons with holes: 1 if it is inside a polygon (and not in a hole),
/// 0 if it is on the boundary, -1 if it is outside.
template <typename CS>
int pointInGeometry(const Point & point, const ArealGeometry & geometry)
{
    return Detail::pointInPolygons(
        geometry.ringCount(),
        [&](size_t position) { return geometry.ring(position).ring_index < 0; },
        [&](size_t position) { return PointInRing<CS>::apply(point, geometry.ring(position).points); });
}

/// The same for a geometry that is given as a list of rings. Always -1 if the geometry is not areal.
template <typename CS>
int pointInGeometry(const Point & point, const GeometryView & geometry)
{
    if (geometry.dimension != Dimension::Areal)
        return -1;

    return Detail::pointInPolygons(
        geometry.parts.size(),
        [&](size_t position) { return geometry.parts[position].starts_polygon; },
        [&](size_t position) { return PointInRing<CS>::apply(point, geometry.parts[position].points()); });
}

}
