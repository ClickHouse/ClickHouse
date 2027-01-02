#pragma once

#include <Common/Geometry/Types.h>

/** Area, perimeter, length and ring correction.
  *
  * Except for `unsignedRingArea`, the results are bit-identical to those of Boost.Geometry for the default
  * Cartesian and spherical equatorial (degrees) strategies: the same floating-point operations are done in the same order.
  *
  * In the spherical coordinate system the results are for the unit sphere: an area is in steradians,
  * a length is in radians.
  *
  * The functions are defined for the coordinate systems `Cartesian` and `Spherical`.
  */

namespace DB::Geo
{

/// The signed area of a ring exactly as `boost::geometry::area` computes it for a ring whose points are `ring`:
/// positive for clockwise. No implicit closing, no reordering. A ring of less than 4 points has no area.
///
/// The area can be a negative zero: in the Cartesian coordinate system if it underflows, and in the spherical one
/// for some rings of zero area around a pole.
template <typename CS>
Float64 ringArea(PointsView ring);

/// The area of a ring independent of its winding. On the sphere, an edge between opposite meridians
/// follows the shorter arc through the north or south pole.
template <typename CS>
Float64 unsignedRingArea(PointsView ring);

/// As `boost::geometry::area` for a polygon or a multi-polygon: the sum over the rings as they are given
/// (the areas of interior rings are added, and they are negative when the rings are counterclockwise).
/// 0 for point-like and linear geometries.
///
/// A geometry of one ring is measured as a polygon without holes. This is `ringArea` of the ring, except that
/// a negative zero becomes a positive one: Boost.Geometry gives a negative zero for a ring and never for a polygon.
template <typename CS>
Float64 area(const GeometryView & geometry);

/// As `boost::geometry::perimeter` for areal geometries: the sum of the lengths of the lines through the points
/// of the rings (a ring that is not closed is measured without the closing segment).
/// 0 for point-like and linear geometries.
template <typename CS>
Float64 perimeter(const GeometryView & geometry);

/// As `boost::geometry::length` for a linestring or a multi-linestring. 0 for point-like and areal geometries.
template <typename CS>
Float64 length(const GeometryView & geometry);

/// The length of one line through the points (the building block of the two above).
template <typename CS>
Float64 lineLength(PointsView line);

/// As `boost::geometry::correct` for a ring (treated as an exterior ring), a polygon and a multi-polygon:
/// closes the rings and fixes their orientation (exterior clockwise, interior counterclockwise).
template <typename CS>
void correct(Ring & ring);
template <typename CS>
void correct(Polygon & polygon);
template <typename CS>
void correct(MultiPolygon & multi_polygon);

/// The same with the direction of the exterior rings given: with `RingOrder::Counterclockwise` the exterior rings
/// become counterclockwise and the interior rings clockwise.
template <typename CS>
void correct(Ring & ring, RingOrder order);
template <typename CS>
void correct(Polygon & polygon, RingOrder order);
template <typename CS>
void correct(MultiPolygon & multi_polygon, RingOrder order);

/// What `correct` would do to a ring, without changing it: used by algorithms that read rings in corrected order
/// without copying them. `is_exterior` selects the target orientation.
/// The corrected ring is the ring with its first point appended (if `append_first`), then reversed (if `reverse`).
struct RingCorrection
{
    bool reverse = false;      /// the points must be read in reverse order
    bool append_first = false; /// the first point must be appended at the end (ring is not closed)
};

template <typename CS>
RingCorrection ringCorrection(PointsView ring, bool is_exterior);

}
