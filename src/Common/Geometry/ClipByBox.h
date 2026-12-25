#pragma once

#include <Common/Geometry/Geometry.h>

/** Clipping of a geometry by a rectangle with sides parallel to the axes, in the plane: `ST_ClipByBox2D` of PostGIS 3.7.
  *
  * It is the fast clipping that needs no general overlay of polygons:
  * - a point is kept if it is strictly inside the rectangle;
  * - of a line the pieces that go through the inside of the rectangle are kept: a piece that only touches the border
  *   or goes along it is not, and a line that touches the border from the inside is not cut there;
  * - a polygon is cut by the four lines of the sides one after another. The rings are cut where they meet the line,
  *   and the pieces that are inside are joined along the line into new rings, so a polygon that the rectangle
  *   divides gives several polygons, and a hole that reaches the border becomes a part of the exterior ring.
  *   No pair of rings is joined by a bridge of zero width, as the algorithm of Sutherland and Hodgman does.
  *
  * The result of the clipping of a valid polygon is a valid polygon or multi-polygon: the rings are closed, the exterior
  * rings are clockwise and the holes are counterclockwise. A hole that touches the border of the rectangle in one point
  * stays a hole, and a hole that touches it in two points divides the polygon (`ST_ClipByBox2D` gives a polygon
  * that is not valid there). The coordinates of the new points are calculated in floating point, so they are exact
  * only on the lines of the rectangle.
  *
  * Rings of a polygon can touch in a point that is not a vertex of both of them: such a point is made a vertex of both
  * before the clipping, so a polygon with holes can get more vertices on its edges.
  *
  * Rings of the geometry are closed, in any orientation; coordinates are finite.
  */

namespace DB::Geo
{

/// `ST_ClipByBox2D(geometry, box)` with the box `[xmin, xmax] x [ymin, ymax]` (the bounds can be given in any order,
/// and can be infinite).
///
/// The type of the result: a geometry that is strictly inside the rectangle is returned as it is; otherwise points give
/// a `Point` or a `MultiPoint`; lines give a `LineString` or a `MultiLineString`; polygons give a `Polygon` or
/// a `MultiPolygon`. If nothing is inside, the result is the empty geometry of the type of the argument
/// (PostGIS returns `GEOMETRYCOLLECTION EMPTY` in some of these cases).
///
/// Returns false (NULL in PostGIS) if the rectangle has no inside (zero width or height) and the geometry is not
/// apart from it, or if a bound or a coordinate of the geometry is NaN.
bool clipByBox(const GeometryView & geometry, Float64 xmin, Float64 ymin, Float64 xmax, Float64 ymax, Geometry & result);

/// The same, where the rectangle is the bounding box of the geometry `box`.
/// Returns false also if `box` has no points or has a coordinate that is NaN.
bool clipByBoxOfGeometry(const GeometryView & geometry, const GeometryView & box, Geometry & result);


/// The parts of the clipping of polygons that the subdivision uses as well.
namespace Detail
{

/// Rings of polygons in one array. Every ring is closed and has the inside of the polygons on its right:
/// the exterior rings are clockwise and the holes are counterclockwise. Which hole is in which exterior ring is not kept.
struct ClipRings
{
    Vector<Point> points;
    Vector<UInt64> ring_ends;

    void clear()
    {
        points.clear();
        ring_ends.clear();
    }

    [[nodiscard]] size_t ringCount() const { return ring_ends.size(); }

    [[nodiscard]] PointsView ring(size_t index) const
    {
        const size_t begin = index == 0 ? 0 : ring_ends[index - 1];
        return PointsView(points.data() + begin, ring_ends[index] - begin);
    }
};

/// The half of the plane on one side of a vertical or a horizontal line.
struct ClipHalfPlane
{
    /// The line is `x = value`, otherwise `y = value`.
    bool is_vertical = true;
    Float64 value = 0;
    /// The half where the coordinate is greater than `value`, otherwise where it is less.
    bool keep_greater = true;
};

/// A coordinate of the geometry is NaN. Such points have no order, so nothing here works with them.
bool hasNaN(const GeometryView & geometry);

/// A point where two rings touch can be a vertex of one of them only, inside an edge of the other one.
/// Makes it a vertex of both: only such rings are joined correctly when a clipping joins them.
/// Returns true if there were such points.
bool insertTouchPoints(ClipRings & rings);

/// Twice the area of a closed ring: positive if the ring is clockwise.
Float64 doubledClockwiseArea(PointsView ring);

/// Adds a ring of a polygon to `rings`, closed and oriented as `ClipRings` needs. A ring without area is not added.
void appendOrientedRing(PointsView ring, bool is_exterior, ClipRings & rings);

/// What the rings that a clipping gives can be like.
struct ClipOutcome
{
    /// Pieces of rings meet in a point of the line, so a ring can go through this point more than once.
    bool has_meeting_pieces = false;
    /// Pieces of different rings of the input are joined into one ring: if these rings have a common point,
    /// the ring goes through it more than once.
    bool has_joined_rings = false;
};

/// The clipping of polygons by a half-plane. An object keeps its memory between the calls.
class RingClipper
{
public:
    /// Writes the rings of the part of the polygons that is in the half-plane (with its border) to `output`.
    /// Points that are repeated one after another are written once.
    ///
    /// A ring of the output can go through a point more than once: a hole that touches the line is a part of the ring
    /// around it, and rings of the input that have a common point can be joined into one ring. The next clipping
    /// can take such rings (a hole that touches two lines divides the polygon), and `normalizeRings` makes rings
    /// of the standard form of them. The result tells if there can be such rings.
    ClipOutcome clip(const ClipRings & input, const ClipHalfPlane & half_plane, ClipRings & output);

private:
    /// A part of a ring that is strictly inside the half-plane, with its ends on the line: `piece_points[begin .. end)`.
    struct Piece
    {
        UInt64 begin = 0;
        UInt64 end = 0;
        /// The ring of the input that it is a part of.
        UInt64 ring = 0;
    };

    /// An end of a piece on the line.
    struct Event
    {
        /// The place on the line, in the direction that has the half-plane on the right.
        Float64 position = 0;
        /// The direction of the piece at this end: it grows as the direction turns from backwards along the line
        /// to forwards.
        Float64 slope = 0;
        UInt32 piece = 0;
        /// The piece starts here, otherwise it ends here.
        bool is_start = false;
    };

    Vector<Point> piece_points;
    Vector<Piece> pieces;
    Vector<Event> events;
    Vector<UInt32> next_piece;
    Vector<UInt32> open_ends;
    Vector<UInt32> unmatched_starts;
};

/// Makes rings of the standard form: no ring goes through a point more than once, and the rings around a connected
/// part of the inside touch in one point at most. The rings are joined anew in every point that is a vertex of the rings
/// more than once: a hole that touches the ring around it in one point becomes a ring by itself, and a hole that
/// touches it in two points divides it into two rings. Rings without area are dropped.
///
/// A point where a hole touches a straight side of a ring that goes along a line of a clipping is a vertex of both
/// rings. If `keep_touch_points` is false, it is taken out of the side, which does not need it. It must be kept
/// if the rings are clipped further: only the rings that touch in a vertex of both of them are joined correctly.
///
/// Returns true if the rings have common points.
bool normalizeRings(const ClipRings & input, bool keep_touch_points, ClipRings & output);

/// Makes polygons of the rings: every hole goes to the smallest exterior ring that it is in. The result is
/// a `MultiPolygon` with the polygons in the order of their exterior rings.
void assemblePolygons(const ClipRings & rings, Geometry & result);

}

}
