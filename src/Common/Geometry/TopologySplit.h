#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/TopologyOverlay.h>
#include <Common/Geometry/Types.h>

#include <memory>

/** Cutting a geometry by another one and the common paths of lines, as PostGIS computes them
  * (`ST_Split`, `ST_SharedPaths`). The behaviour of PostGIS was found by experiments with it.
  *
  * The coordinates must be finite (`BAD_ARGUMENTS` otherwise). Coordinates of extreme magnitudes are moved to the usual
  * ones and back (`TopologyScaling.h`).
  */

namespace DB::Geo
{

/// The operations as an object that keeps the memory of the intermediate data between calls.
/// An object is used by one thread at a time.
class TopologySplitter
{
public:
    TopologySplitter();
    ~TopologySplitter();

    TopologySplitter(const TopologySplitter &) = delete;
    TopologySplitter & operator=(const TopologySplitter &) = delete;

    /** `ST_Split`: the pieces of `input` cut by `blade`, in the order of PostGIS (which returns them as
      * a `GEOMETRYCOLLECTION`). The pieces are `LineString` or `Polygon` geometries; an input that is not cut is
      * one piece. The elements of a `MultiLineString` or a `MultiPolygon` are cut one by one, and their pieces follow
      * each other; an empty multi-geometry has no pieces, an empty line or polygon is one empty piece.
      *
      * A line by a point. The point cuts the line if it is on the line and is not its first or last point:
      * the distance from the point to a segment, calculated in double precision as PostGIS does, must be exactly zero
      * (there is no tolerance; PostGIS built with fused multiply-add, as on AArch64, can decide differently about
      * points whose products are not exact). The line is cut once, in the first segment that the point is on,
      * even if the line passes the point again. Repeated points of the line are removed from the pieces.
      *
      * A line by several points (`MultiPoint`). The points cut the pieces one after another. The order of the pieces
      * is the one of PostGIS: it starts with the line as the only piece; when a point cuts a piece, the second half
      * takes the place of the piece and the first half goes to the end of the list. A `MultiPoint` that cuts nothing
      * leaves the line as it is.
      *
      * A line by lines, or by the boundaries of polygons. The line is cut in the points where it meets the blade
      * (the points of their intersection as `OverlayEngine` computes it); the pieces go along the line and have
      * its direction. The ends of the blade cut too; a blade that only touches an end of the line cuts nothing.
      * If the line and the blade have a common piece of a non-zero length, it is `BAD_ARGUMENTS` ("Splitter line has
      * linear intersection with input", as in PostGIS). The line is not cut where it crosses itself.
      * PostGIS works in two ways, and both are reproduced:
      * - A line that does not meet itself (its ends can be one point) is cut exactly in the intersection points.
      *   Its repeated points are kept, and it is the noder of PostGIS that decides what happens to them: a point
      *   that is repeated is cut out as a piece of zero length (the pieces are the line up to the point, the piece
      *   of two equal points, and the rest; equal pieces of zero length are returned once) if the blade passes through
      *   it, or if the direction of the line changes its quadrant in it, or if it is an end of a closed line, or if it
      *   is there three or more times and the blade meets the line inside a segment of either. A point that is there
      *   three or more times and is not cut out is cut in its inner repetitions. All of that is so also for a blade
      *   that does not meet the line.
      * - A line that crosses, touches or overlaps itself is cut by the points one by one, in the order of
      *   the intersection: a point cuts every piece that it is on, once, in its first place in the piece, if it is not
      *   an end of the piece. So such a line is cut in a point that it passes several times only at the first pass,
      *   unless the passes are already in different pieces. The cut is in the projection of the point on the segment
      *   of the piece, which can differ from the point in the last digit. Repeated points are kept: of the repetitions
      *   of a point that is cut the first one ends a piece and all of them start the next piece.
      *   For such lines the result can differ from PostGIS: it takes the nearest place of a point by distances that
      *   it calculates with rounding errors, and the order of the points of an intersection is not always the same,
      *   so the pass that is cut, and the last digit of a cut point in a segment that several points cut, can be other
      *   ones (about 2% and 9% of random lines that cross themselves). A blade that does not meet such a line leaves it
      *   as one piece, and PostGIS terminates abnormally.
      *
      * A polygon by lines. The pieces are the faces that the boundary of the polygon and the blade enclose together,
      * those of them that are inside the polygon, as `polygonize` returns them: exterior rings are clockwise, holes
      * are counterclockwise, and a ring starts where the polygonization starts it. It is so also when the blade
      * cuts nothing (the polygon is one piece with its rings rebuilt, as in PostGIS); only an empty blade leaves
      * the polygon as it is. A blade that ends inside the polygon cuts nothing, but its point on the boundary
      * becomes a vertex. A closed blade inside the polygon cuts it into the polygon with a hole and the inside.
      * The polygon is expected to be valid. As in PostGIS, it is `BAD_ARGUMENTS` ("Splitting polygonal geometry failed
      * to preserve area") if the area of the pieces differs from the area of the polygon by more than its millionth
      * part, which is so for most polygons that are not valid; for the rest of them the pieces are the faces that have
      * a point inside an odd number of the rings, and PostGIS can choose other faces. Whether a face is inside is decided
      * exactly, without a tolerance, so a piece can be as thin and the coordinates as small as the numbers allow.
      *
      * Other combinations are `BAD_ARGUMENTS` with the messages of PostGIS: points cannot be cut; a polygon is cut only
      * by lines. Differences from PostGIS, besides the ones above: an empty `Point` as the blade of a line cuts nothing
      * here (PostGIS reports an internal error); a line that ends with repetitions of its last point is not cut by this
      * point (PostGIS returns the line and a piece of one point).
      *
      * The time is O((n + m) log (n + m)) for n and m points of the input and the blade, plus O(n * k) for
      * a `MultiPoint` of k points (pieces whose envelope does not contain a point are skipped).
      */
    void split(OverlayEngine & engine, const GeometryView & input, const GeometryView & blade, Vector<Geometry> & result);

    /** `ST_SharedPaths`: the paths that two linear geometries have in common. `result` gets two `MultiLineString`
      * geometries (PostGIS returns them as a `GEOMETRYCOLLECTION`): the paths that both geometries pass in the same
      * direction, and the paths that they pass in opposite directions; either can be empty.
      *
      * The paths are the lines of the intersection of the geometries (`OverlayEngine`), in its order and with its
      * directions: the common pieces are joined into longer lines where exactly two of them meet, and a line has
      * the direction that the first geometry passes it in (if it passes the line both ways, the direction of
      * the earliest piece). A path is of the same direction if both geometries pass its first segment the same way.
      * If a geometry passes this segment several times, its first segment that covers it decides. PostGIS finds
      * the nearest place of the geometry to two points of the segment, and of several places at the distance zero
      * it gets the one that the rounding errors of its calculation favour: for such geometries (a line that goes
      * forth and back along a path) the path can be in the other list in PostGIS, and it changes its list there
      * when both geometries are moved by the same offset.
      * A path is listed once even if a geometry passes it several times, and it is not cut where the second geometry
      * changes its direction, as in PostGIS.
      *
      * Both geometries must be `LineString` or `MultiLineString` (`BAD_ARGUMENTS` otherwise, as in PostGIS).
      */
    void sharedPaths(OverlayEngine & engine, const GeometryView & a, const GeometryView & b, Vector<Geometry> & result);

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

/// The same as functions, for a single call.

inline void split(const GeometryView & input, const GeometryView & blade, Vector<Geometry> & result)
{
    OverlayEngine engine;
    TopologySplitter().split(engine, input, blade, result);
}

inline void sharedPaths(const GeometryView & a, const GeometryView & b, Vector<Geometry> & result)
{
    OverlayEngine engine;
    TopologySplitter().sharedPaths(engine, a, b, result);
}

}
