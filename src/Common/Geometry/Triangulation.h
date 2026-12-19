#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Types.h>

/** The Delaunay triangulation and the Voronoi diagram of the vertices of a geometry, in the plane
  * (`ST_DelaunayTriangles`, `ST_VoronoiPolygons`, `ST_VoronoiLines` of PostGIS).
  *
  * The results are the ones of PostGIS (GEOS): the same triangles, edges and cells in the same order, every one
  * starting from the same vertex, and the vertices of the Voronoi diagram have the same coordinates to the last bit
  * (they are calculated in double-double arithmetic by the same sequence of operations, see `TriangulationPredicates.h`).
  * The algorithm is the incremental one of JTS, which GEOS follows (see `TriangulationQuadEdge.h`); the distinct points
  * of the geometry are inserted in the order of their coordinates.
  *
  * Differences from PostGIS:
  * - There are no geometry collections: where PostGIS returns a `GEOMETRYCOLLECTION` of polygons, the result is
  *   a `MultiPolygon` of the same polygons in the same order (they do not overlap, but they share edges, so it is
  *   not a valid multi-polygon in the sense of OGC), and an empty `MultiPolygon` or `MultiLineString` instead of
  *   `GEOMETRYCOLLECTION EMPTY`.
  * - The predicates are exact (the side of a point relative to a line and the in-circle test), while GEOS evaluates
  *   them in floating point. So if four or more points are on one circle only within the rounding errors
  *   (points of a circle, a grid with a step that is not a binary fraction), the choice between the possible
  *   triangulations can differ from the one of PostGIS, and it is the same on every platform; and where GEOS fails to
  *   locate a point (`LocateFailureException`) or builds a wrong triangulation of nearly collinear points, the result
  *   here is right. With a tolerance, GEOS sometimes fails to build the Voronoi diagram (`IllegalArgumentException`);
  *   here it is built.
  * - The time is limited. GEOS looks for the triangle of every point by a walk from one and the same edge, which is
  *   about `sqrt(n)` steps for points spread over an area and `n` steps for points along a curve. The triangulation
  *   itself does not depend on where a walk starts, but the edge where it ends decides the order of the Voronoi cells,
  *   their first vertices, and which of two points nearer than the tolerance is dropped. So `delaunayTriangles` without
  *   a tolerance always uses short walks (from the last points inserted nearby), and the other functions walk as GEOS
  *   does while the walks take less than `Detail::default_frame_walk_steps_per_site` steps per point on average, which
  *   is enough for millions of points spread over an area, for a full grid of 300 x 300 points, but only for about
  *   a thousand points on a circle. Beyond that the rest of the walks are short: the diagram is the same, but the
  *   order of its cells and lines and the first vertices of the cells can differ from PostGIS, and under a tolerance
  *   another of two close points can be dropped.
  * - The TIN output of `ST_DelaunayTriangles` (`flags = 2`) is not supported.
  *
  * Exceptions (`BAD_ARGUMENTS`): a coordinate that is not finite (an error in PostGIS too); an extent of the points
  * that is so small relative to the magnitude of their coordinates that the frame of the algorithm degenerates
  * (points on a vertical line with x = 1e20); coordinates so large that the vertices of the Voronoi diagram overflow.
  * More than 2^28 distinct points are the exception `TOO_LARGE_ARRAY_SIZE`.
  */

namespace DB::Geo
{

/// `ST_DelaunayTriangles(g, tolerance, flags)`.
/// `flags = 0`: a `MultiPolygon` of the triangles (each one a polygon of four points, counterclockwise);
/// `flags = 1`: a `MultiLineString` of the edges (each one from its lower end to its higher end in the order of x, then y).
/// Other values of `flags` are an exception.
/// Less than three distinct points, or points on one line, have no triangles: the result is empty
/// (the edges of points on one line are the segments between the neighbours).
/// A point nearer than `tolerance` to a point that is already in the triangulation is dropped
/// (a tolerance that is not positive means none).
void delaunayTriangles(const GeometryView & geometry, Geometry & result);
void delaunayTrianglesWithTolerance(const GeometryView & geometry, Float64 tolerance, Geometry & result);
void delaunayTrianglesWithFlags(const GeometryView & geometry, Float64 tolerance, Int64 flags, Geometry & result);

/// `ST_VoronoiPolygons(g, tolerance, extend_to)`: a `MultiPolygon` of the cells of the Voronoi diagram of the
/// distinct points of the geometry, one cell per point, clipped to a rectangle: the bounding box of the points
/// extended by the larger of its sides in every direction, and extended further to cover the bounding box of
/// `extend_to` if it is given. That box is rounded outwards to `Float32`, as PostGIS keeps the boxes of geometries.
/// A cell is one clockwise ring. Less than two distinct points give an empty result.
/// A negative tolerance, and an `extend_to` without points, are exceptions.
void voronoiPolygons(const GeometryView & geometry, Geometry & result);
void voronoiPolygonsWithTolerance(const GeometryView & geometry, Float64 tolerance, Geometry & result);
void voronoiPolygonsWithExtent(const GeometryView & geometry, Float64 tolerance, const GeometryView & extend_to, Geometry & result);

/// `ST_VoronoiLines(g, tolerance, extend_to)`: a `MultiLineString` of the edges of the same diagram: every edge
/// between two cells once, as a line of two points; the border of the rectangle is not included. Two edges that meet
/// in a point of the border where no other edge ends (a vertex of the diagram that is on the border) are one line
/// of three points, as in PostGIS.
void voronoiLines(const GeometryView & geometry, Geometry & result);
void voronoiLinesWithTolerance(const GeometryView & geometry, Float64 tolerance, Geometry & result);
void voronoiLinesWithExtent(const GeometryView & geometry, Float64 tolerance, const GeometryView & extend_to, Geometry & result);


/// The Delaunay triangulation as arrays, for the algorithms that are built on it.
struct DelaunayTriangulation
{
    static constexpr UInt32 no_triangle = static_cast<UInt32>(-1);

    /// The distinct points of the geometry in the order of x, then y.
    Vector<Point> sites;
    /// Three indexes of `sites` per triangle, counterclockwise; the triangles are in the order of `delaunayTriangles`.
    Vector<UInt32> triangles;
    /// Three per triangle: the triangle on the other side of the edge from the vertex `i` of the triangle to the
    /// next one, or `no_triangle` if the edge is on the border.
    Vector<UInt32> neighbours;

    [[nodiscard]] size_t triangleCount() const { return triangles.size() / 3; }
};

void delaunayTriangulation(const GeometryView & geometry, Float64 tolerance, DelaunayTriangulation & result);


namespace Detail
{

/// The number of steps per point that the walks from the frame may take on average (see `TriangulationQuadEdge.h`):
/// while they take less, the order of the Voronoi cells and the points dropped under a tolerance are the ones of
/// PostGIS. The walks of a million of random points take 72 steps per point, of a grid of 316 x 316 points 247 steps,
/// of 10 000 points on a circle 1980 steps; a short walk takes 2 to 20 steps.
inline constexpr size_t default_frame_walk_steps_per_site = 256;

/// The functions above with the limit of the walks from the frame given (0: no walk starts from the frame), for tests.
void delaunayTrianglesWithWalk(
    const GeometryView & geometry, Float64 tolerance, Int64 flags, size_t frame_walk_steps_per_site, Geometry & result);
void voronoiDiagramWithWalk(
    const GeometryView & geometry,
    Float64 tolerance,
    const GeometryView * extend_to,
    bool lines,
    size_t frame_walk_steps_per_site,
    Geometry & result);

}

}
