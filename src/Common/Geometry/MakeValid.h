#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Types.h>

#include <memory>
#include <string_view>

/** Making a geometry valid, as PostGIS does it (`ST_MakeValid`): a polygon whose rings cross or touch themselves
  * or each other, a hole that is outside of its polygon, polygons of a multi-polygon that overlap, rings without
  * an area and lines of one point become a geometry that is valid in the sense of OGC (`ValidityOGC.h`),
  * and no vertex is lost where it is possible.
  *
  * There are two methods, and they give different results for most of the geometries that are not valid.
  *
  * `Linework` (the default one of PostGIS) takes all rings as lines, cuts them at the points where they meet,
  * and builds the areas that these lines bound, level by level from the outline inwards. For two rings it is
  * the parity rule (a point is inside if a ray from it crosses the lines an odd number of times, where a piece that
  * several rings pass along counts once): an area that two rings cover both, such as a hole that is partly outside
  * of its polygon or the common part of two polygons, is not a part of the result; a ring that is repeated is
  * one ring. In general it is not the parity rule: the lines inside of the outline that bound nothing without
  * the outline change nothing, so of four squares that overlap as a grid of two by two only the common part of
  * all four is not in the result. The source of this method was not read: the steps were found out by experiments
  * with PostGIS, whose results they reproduce, the order of the polygons, the rings and the points included:
  * - the lines are united (cut at their common points, every piece once);
  * - the area of the lines is built as `ST_BuildArea` of PostGIS does it (`buildArea` of `Polygonize.h`): the faces
  *   that the lines bound are found, a face is around another one if it has a hole that is the exterior ring of that
  *   one, and the faces that have an even number of faces around them are united;
  * - the boundary of this area is taken away from the lines, the area of what is left is built again, and so on
  *   while there is an area; the result is the symmetric difference of all these areas;
  * - if there is no area, the result is the lines; if there are no lines, the points that the rings of one point are.
  * A geometry that is valid is returned as it is. A line is not valid only if it has no two different points:
  * it becomes a point. In a multi-line with such a line every other line is united with itself (cut at the points
  * where it crosses itself, but not where it crosses the other lines), as PostGIS does it.
  *
  * `Structure` keeps the meaning of the rings: every ring is made valid alone (the result is everything that the ring
  * goes around), the holes that have a common point with the exterior ring are subtracted from it, the holes that
  * are outside of it become polygons, and the polygons of a multi-polygon are united. It is `GeometryFixer` of JTS
  * (GEOS, and so PostGIS, has a port of it), with the operations of `TopologyOverlay.h` in place of the buffer
  * by zero and the overlay of JTS, and with the order of the polygons, the rings and the points that the buffer
  * of JTS gives (`MakeValidRing.h`). This method processes valid geometries too: the exterior rings become clockwise
  * and the holes counterclockwise, repeated points are removed.
  *
  * What a geometry collapses to. PostGIS returns a `GEOMETRYCOLLECTION` if the result has parts of different
  * dimensions: polygons together with the lines of the rings that bound nothing (a spike, a ring of two points)
  * and the points of the rings of one point. There is no such type here, so the result is the parts of the highest
  * dimension: the polygons if there are any (it is `ST_CollectionExtract(ST_MakeValid(geometry), 3)` of PostGIS),
  * otherwise the lines, otherwise the points. With `Structure` the parts without an area are dropped unless
  * `keep_collapsed` is set, as in PostGIS: a polygon without an area is an empty polygon, a line of one point
  * is an empty line. With `keep_collapsed` a polygon without an area is the line of its exterior ring or a point
  * (an empty line for a polygon without points, as in PostGIS), a line of one point is a point.
  *
  * The type of the result: a multi-geometry stays a multi-geometry (a `MultiPolygon` of one polygon is returned
  * as a `MultiPolygon`), a single one becomes a multi-geometry only if it gives several parts. A `Ring` is
  * a polygon without holes; it is returned as a `Ring` only if it is valid and the method is `Linework`.
  *
  * Arguments. A geometry of any type, as it is stored:
  * - a ring whose last point is not its first point is closed, as everywhere in ClickHouse (PostGIS cannot
  *   read such a ring);
  * - points with a NaN or an infinite coordinate are removed, as PostGIS removes the ones with NaN (it cannot
  *   read an infinite coordinate from a text);
  * - rings and lines without points are skipped (but a valid geometry is returned as it is, with them).
  *
  * The result of a geometry that needed a repair: polygons with closed rings, the exterior rings clockwise and
  * the holes counterclockwise, as the operations of `TopologyOverlay.h` return them. It is valid, unless
  * the coordinates are so large or so small that their products are not finite numbers or are zeros (around
  * 1e150 and 1e-150): the predicates are not exact there, and the result can be anything, or an exception.
  *
  * Where the result is not the one of PostGIS, apart from the collections:
  * - `Structure`, a ring that passes along a segment twice in one direction: PostGIS returns two polygons with
  *   a common edge, which is not valid; here it is their union. If such a ring is a part of a multi-polygon or
  *   has holes, PostGIS unites them later, and the result is the same area, sometimes from another first point
  *   or with one more vertex.
  * - `Structure`, a ring whose crossing points are so close that JTS cannot build the area of it: JTS repeats
  *   the calculation with the coordinates rounded to 12 significant digits, so its crossing points differ
  *   from the ones here after these digits, and the ring can start from another point.
  * - `Structure` with `keep_collapsed`, or a polygon whose holes leave only a line of it: the union of polygons
  *   and lines of PostGIS gives the polygons more vertices (where the lines meet them) or another order;
  *   here the lines are not a part of a result that has an area.
  * - `Linework`, a polygon or a multi-polygon whose first ring is one point that is not on the other rings:
  *   PostGIS returns NULL; here it is the area of the other rings.
  * - `Linework`, many faces: the same polygons can be listed in another order, or a ring can start from another
  *   point, where the order of an operation of `TopologyOverlay.h` is not the one of PostGIS; the usual case is
  *   the union of more than 16 faces (`OverlayEngine::unionAll` says why).
  */

namespace DB::Geo
{

enum class MakeValidMethod : UInt8
{
    Linework,
    Structure,
};

struct MakeValidOptions
{
    MakeValidMethod method = MakeValidMethod::Linework;
    /// For `Structure`: a part that has collapsed (a polygon without an area, a line of one point) is returned
    /// as a geometry of a lower dimension instead of being dropped.
    bool keep_collapsed = false;
};

/** The options as PostGIS writes them: `method=linework|structure` and `keepcollapsed=true|false`, separated
  * by spaces, like `method=structure keepcollapsed=true`. The names and the values are in any letter case.
  * If a name is there twice, the first one counts; unknown names are skipped; an empty string is the defaults.
  * `keepcollapsed` has no effect on the method `linework`. Throws `BAD_ARGUMENTS` for a word without `=`
  * and for a value that is not one of the listed ones, as PostGIS does.
  */
MakeValidOptions parseMakeValidOptions(std::string_view parameters);

/// The operation as an object that keeps the memory of the intermediate data between calls: a caller that
/// processes many geometries should use one object for all of them. An object is used by one thread at a time.
class MakeValidWorkspace
{
public:
    MakeValidWorkspace();
    ~MakeValidWorkspace();

    MakeValidWorkspace(const MakeValidWorkspace &) = delete;
    MakeValidWorkspace & operator=(const MakeValidWorkspace &) = delete;

    /// `result` must not be the memory that `geometry` refers to.
    void makeValid(const GeometryView & geometry, const MakeValidOptions & options, Geometry & result);

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

/// `ST_MakeValid(geometry)`.
void makeValid(const GeometryView & geometry, Geometry & result);

/// `ST_MakeValid(geometry, parameters)`.
void makeValid(const GeometryView & geometry, std::string_view parameters, Geometry & result);

}
