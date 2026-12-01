#pragma once

#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/Types.h>

#include <algorithm>
#include <cmath>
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
/// `PointInRing<CS>::Bounds` is what `bounds(ring)` remembers about a ring to answer faster for many points, and
/// `PointInRing<CS>::Probe` is what `probe(point)` prepares of a point to ask about many rings:
/// `certainlyOutside(bounds, probe)` is true only if `apply` returns -1 for the point and the ring, and costs nothing.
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

    /// The coordinates `x` on the two sides of the `x` of a point (`px`) that are certainly not equal to it within
    /// the tolerance of `Math::equals`: `x < lower` gives `x < px && !Math::equals(x, px)`,
    /// and `x > upper` gives `x > px && !Math::equals(x, px)`.
    ///
    /// The tolerance of `Math::equals(x, px)` is the machine epsilon multiplied by the largest of `|x|`, `|px|` and 1.
    /// For `x` whose magnitude is not larger than `max(|px|, 1)`, a distance of more than one such epsilon is enough.
    /// For `x` of a larger magnitude on the far side of zero the distance is at least `|x|`,
    /// and on the same side as `px` the distance of 7 epsilons of `|px|` is more than one epsilon of `|x|`.
    /// The margin is 8 epsilons: one is for the rounding of the bounds themselves.
    /// If `px` is not finite the bounds are not ordered and no `x` is beyond them.
    struct Probe
    {
        Float64 lower;
        Float64 upper;

        /// -1: certainly on the left of the point; 1: certainly on the right; 0: has to be compared with the tolerance.
        int zone(Float64 x) const { return x < lower ? -1 : (x > upper ? 1 : 0); }
    };

    static Probe probe(const Point & point)
    {
        const Float64 margin = 8 * std::numeric_limits<Float64>::epsilon() * std::max(std::fabs(point.x), 1.0);
        return Probe{point.x - margin, point.x + margin};
    }

    /// All points of the ring are on one side of the vertical line of the point, and none is on the line
    /// within the tolerance: no segment is counted and the point is on no segment.
    static bool certainlyOutside(const Bounds & bounds, const Probe & probe)
    {
        return bounds.max_x < probe.lower || bounds.min_x > probe.upper;
    }

    static bool certainlyOutside(const Bounds & bounds, const Point & point) { return certainlyOutside(bounds, probe(point)); }
};

/// On the sphere a ring is made of arcs of great circles, and the point is counted by its meridian.
/// The longitudes can be given in any turn around the sphere (190 is the same as -170).
template <>
struct PointInRing<Spherical>
{
    static int apply(const Point & point, PointsView ring);

    /// Nothing is known in advance about a ring that could tell that a point is outside:
    /// a ring on the sphere can go around a pole or over the antimeridian.
    struct Bounds
    {
    };

    struct Probe
    {
    };

    static Bounds bounds(PointsView) { return {}; }
    static Probe probe(const Point &) { return {}; }
    static bool certainlyOutside(const Bounds &, const Probe &) { return false; }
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
