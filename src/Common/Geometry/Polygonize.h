#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Types.h>

#include <memory>
#include <span>

/** Building polygons from linework, as PostGIS does it (`ST_Polygonize`, `ST_BuildArea`).
  *
  * The algorithm is `Polygonizer` of JTS (which GEOS, and so PostGIS, has a port of): the lines are the edges
  * of a planar graph; the edges that cannot bound a polygon are removed (the "dangles", which have a free end, and
  * the "cut edges", which have the same face on both sides); the walks around the faces of what is left are the rings;
  * a clockwise ring is the exterior ring of a polygon, and a counterclockwise one is a hole of the smallest polygon
  * that contains it.
  *
  * The lines must be noded: they meet only at their ends (`node` of `Noding.h` makes such lines of any lines).
  * Nothing is checked or repaired, as in PostGIS: where the lines cross each other in other points, the polygons
  * are built as if they did not (a line that crosses another one in the middle is most likely a dangle, a ring that
  * crosses itself is not a ring), and a line that is there twice bounds nothing.
  *
  * Coordinates of extreme magnitudes are moved to the usual ones and back (`TopologyScaling.h`).
  */

namespace DB::Geo
{

/** `ST_Polygonize`: all polygons that the lines of the geometries bound (the faces of the linework).
  *
  * The geometries are of any types: the lines of linear geometries and the rings of areal ones are the linework
  * (a ring that is not closed gets its closing segment), and points are ignored.
  *
  * `result` gets one `Polygon` per face, in the order of PostGIS (which returns them as a `GEOMETRYCOLLECTION`):
  * the order of the lines that the exterior rings start with. The polygons are valid, the exterior rings are clockwise
  * and the holes are counterclockwise, the rings are closed and without repeated points. A polygon that is inside
  * a hole of another one is a separate polygon, so the polygons do not overlap if the lines are noded. No polygons
  * (the lines bound nothing, or there are no lines) is an empty `result`.
  *
  * Throws `BAD_ARGUMENTS` if a coordinate is not finite. The time is O(n log n) for n points.
  */
void polygonize(std::span<const GeometryView> geometries, Vector<Geometry> & result);

/** `ST_BuildArea`: the area that the linework of a geometry bounds, taking the rings inside of other rings as holes.
  *
  * The faces of the linework are found as by `polygonize`. A face is around another one if it has a hole that is
  * the exterior ring of that one, so that the inner face fills the hole alone. A face is a part of the area if the number
  * of the faces around it, the faces around those and so on, is even (so of three squares inside each other the result
  * is the outer one with the middle one as a hole, and the inner one), and the result is the union of these faces:
  * faces with a common edge become one polygon. The faces that fill a hole together (the hole is divided by lines) have
  * nothing around them: they are all in the area, and the hole disappears. It is what PostGIS does, found by experiments.
  *
  * `result` is a `Polygon` or a `MultiPolygon` as `unionAll` of `TopologyOverlay.h` returns it for the faces in the order
  * of the areas of their envelopes, from the largest one (the order of PostGIS); a single face is returned
  * as `polygonize` makes it. If the lines bound nothing, it is an empty `Polygon` (PostGIS returns NULL
  * then, and `POLYGON EMPTY` for an empty geometry).
  */
void buildArea(const GeometryView & geometry, Geometry & result);

class OverlayEngine;

/// The same as an object that keeps the memory of the intermediate data between calls: a caller that processes
/// many geometries should use one object for all of them. An object is used by one thread at a time.
class PolygonizeWorkspace
{
public:
    PolygonizeWorkspace();
    ~PolygonizeWorkspace();

    PolygonizeWorkspace(const PolygonizeWorkspace &) = delete;
    PolygonizeWorkspace & operator=(const PolygonizeWorkspace &) = delete;

    /// The polygons that `result` has already are written over, so that their memory is reused too.
    void polygonize(std::span<const GeometryView> geometries, Vector<Geometry> & result);

    /// `engine` computes the union of the faces.
    void buildArea(OverlayEngine & engine, const GeometryView & geometry, Geometry & result);

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

}
