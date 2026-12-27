#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Interrupt.h>

#include <optional>
#include <span>
#include <string_view>

/** Accessors of geometries: the functions of PostGIS that read the structure and the coordinates of a geometry
  * (`ST_NPoints`, `ST_GeometryN`, `ST_ExteriorRing`, `ST_Envelope`, `ST_Boundary`, `ST_Dump` and so on).
  *
  * Every function returns what PostGIS 3.7 returns for the same geometry, with these conventions:
  *
  * - NULL of PostGIS (a wrong geometry type, an index out of range, an empty geometry) is `false` or `std::nullopt`;
  *   an error of PostGIS is an exception with the code `BAD_ARGUMENTS`.
  * - The geometries are not collections of geometries of different types: these are the business of `Collections.h`.
  *   Where PostGIS returns `GEOMETRYCOLLECTION EMPTY` for a geometry that is not a collection, the result is an empty
  *   geometry of the type that the function returns otherwise (it is said at the function).
  * - `Ring` is a polygon without holes, and `Box` is a ring. A function that returns its argument or a part of it
  *   keeps the type `Ring`.
  *
  * The geometries are taken as they are stored:
  *
  * - Coordinates can be NaN or infinite; nothing is checked. A point of a `MultiPoint` whose coordinates are NaN
  *   is a point like any other (PostGIS has empty points inside a `MULTIPOINT` and skips them).
  * - A ring can be not closed. PostGIS has only closed rings. The functions that count or list the points
  *   (`nPoints`, `points`, `dumpPoints`, `summary`) count the points that are stored; the functions that return a ring
  *   as a line (`exteriorRing`, `interiorRingN`, `boundary`, `dumpSegments`) return the closed line: they repeat
  *   the first point at the end if the ring is not closed.
  * - A polygon without points is an empty polygon, whatever the number of its (empty) rings.
  * - An element of a multi-geometry can be empty (`MULTILINESTRING(EMPTY, (0 0, 1 1))`): an empty part of
  *   a `MultiLineString`, a polygon without points of a `MultiPolygon`. It is counted as an element, as in PostGIS.
  */

namespace DB::Geo
{

/// The name of the type as `GeometryType` of PostGIS returns it: `POINT`, `MULTIPOINT`, `LINESTRING`, `MULTILINESTRING`,
/// `POLYGON` (also for `Ring` and `Box`), `MULTIPOLYGON`.
std::string_view geometryTypeName(GeometryType type);

/// The name of the type as `ST_GeometryType` returns it: `ST_Point`, `ST_MultiPoint`, `ST_LineString`,
/// `ST_MultiLineString`, `ST_Polygon` (also for `Ring` and `Box`), `ST_MultiPolygon`.
std::string_view geometryTypeNameST(GeometryType type);

/// The same for a geometry: `GeometryType` and `ST_GeometryType`.
void geometryType(const GeometryView & geometry, String & result);
void geometryTypeST(const GeometryView & geometry, String & result);

/// `ST_Dimension`: 0 for points, 1 for lines, 2 for polygons, also if the geometry is empty.
Int64 topologicalDimension(const GeometryView & geometry);

/// `ST_CoordDim`, `ST_NDims`: always 2.
Int64 coordDim(const GeometryView & geometry);

/// `ST_NPoints`: the number of points of the geometry.
UInt64 nPoints(const GeometryView & geometry);

/// `ST_NumPoints`: the number of points of a `LineString`; NULL for the other types.
std::optional<UInt64> numPoints(const GeometryView & geometry);

/// `ST_NumGeometries`: the number of elements of a multi-geometry (the empty ones too), 1 for the other types,
/// and 0 for a geometry without points.
UInt64 numGeometries(const GeometryView & geometry);

/// `ST_GeometryN`: the element `n` (from 1) of a multi-geometry; a geometry of another type is its only element.
/// NULL if there is no such element or the geometry has no points.
bool geometryN(const GeometryView & geometry, Int64 n, Geometry & result);

/// `ST_NumInteriorRings`, `ST_NumInteriorRing`: the number of holes of a polygon; NULL for the other types.
std::optional<UInt64> numInteriorRings(const GeometryView & geometry);

/// `ST_NRings`: the number of rings of the polygons; 0 for the other types.
UInt64 nRings(const GeometryView & geometry);

/// `ST_StartPoint`: the first point of the geometry (of any type). NULL if the geometry or its first element is empty.
bool startPoint(const GeometryView & geometry, Point & result);

/// `ST_EndPoint`: the last point of a `LineString`. NULL for the other types and for an empty line.
bool endPoint(const GeometryView & geometry, Point & result);

/// `ST_PointN`: the point `n` of a `LineString`: from 1, or from -1 for the points counted from the end.
/// NULL for the other types and if there is no such point.
bool pointN(const GeometryView & geometry, Int64 n, Point & result);

/// `ST_ExteriorRing`: the exterior ring of a polygon as a `LineString` (an empty line for an empty polygon).
/// NULL for the other types, a `MultiPolygon` included.
bool exteriorRing(const GeometryView & geometry, Geometry & result);

/// `ST_InteriorRingN`: the hole `n` (from 1) of a polygon as a `LineString`. NULL for the other types and
/// if there is no such hole.
bool interiorRingN(const GeometryView & geometry, Int64 n, Geometry & result);

/// `ST_IsClosed`. A `LineString` is closed if its first point is equal to the last one; a `MultiLineString` if all its
/// lines are closed; points and polygons are closed. A geometry without points and a multi-geometry with an empty
/// element are not closed.
bool isClosed(const GeometryView & geometry);

/// `ST_IsCollection`: the type is a multi-geometry.
bool isCollection(const GeometryView & geometry);

/// `ST_X`, `ST_Y`: the coordinate of a `Point`; NULL for an empty point. Throws an exception for the other types.
std::optional<Float64> pointX(const GeometryView & geometry);
std::optional<Float64> pointY(const GeometryView & geometry);

/// `ST_XMin`, `ST_XMax`, `ST_YMin`, `ST_YMax`: the sides of the bounding box; NULL for a geometry without points.
/// The bounding box of a polygon is the one of its exterior ring, as in PostGIS.
std::optional<Float64> xMin(const GeometryView & geometry);
std::optional<Float64> xMax(const GeometryView & geometry);
std::optional<Float64> yMin(const GeometryView & geometry);
std::optional<Float64> yMax(const GeometryView & geometry);

/// The bounding box of a geometry that has points; false if it has none.
bool boundingBox(const GeometryView & geometry, Box & box);

/// The geometry that PostGIS makes of a bounding box (the cast of `box2d` to `geometry`): a `Point` if the box
/// is a point, a `LineString` of two points if it has no width or no height, and otherwise the `Polygon`
/// `(xmin ymin, xmin ymax, xmax ymax, xmax ymin, xmin ymin)`: clockwise.
void boxToGeometry(const Box & box, Geometry & result);

/// `ST_Envelope`: the bounding box as a geometry (see `boxToGeometry`). An empty geometry is returned as it is.
void envelopeAsGeometry(const GeometryView & geometry, Geometry & result);

/// `ST_Extent`, which is an aggregate function in PostGIS: the bounding box of all the geometries as a geometry
/// (see `boxToGeometry`). The geometries without points do not count; false if no geometry has a point.
bool extentAsGeometry(std::span<const GeometryView> geometries, Geometry & result);

/// `ST_BoundingDiagonal`: the line from the minimum to the maximum corner of the bounding box; an empty line
/// for an empty geometry.
///
/// Differences from PostGIS: with `fits = false` PostGIS returns the corners of the box that it caches with
/// the geometry, which is rounded outwards to single precision; here the box is always exact, as with `fits = true`.
/// And for an empty geometry with `fits = true` PostGIS returns `LINESTRING(0 0, 0 0)`; here the line is empty.
void boundingDiagonal(const GeometryView & geometry, Geometry & result);
void boundingDiagonalFits(const GeometryView & geometry, bool fits, Geometry & result);

/// `ST_Expand`: the bounding box enlarged by `units` (or by `dx` and `dy`) in every direction as the polygon
/// `(xmin ymin, xmin ymax, xmax ymax, xmax ymin, xmin ymin)`, also if it has no width or no height.
/// The sizes can be negative; the corners are not put in order then. An empty geometry is returned as it is.
void expandedEnvelope(const GeometryView & geometry, Float64 units, Geometry & result);
void expandedEnvelopeXY(const GeometryView & geometry, Float64 dx, Float64 dy, Geometry & result);

/// `ST_Points`: all points of the geometry as a `MultiPoint`, in their order, with the repeated ones.
void points(const GeometryView & geometry, Geometry & result);

/// `ST_Boundary`:
/// - of points: nothing (an empty `Point` for a `Point`, an empty `MultiPoint` for a `MultiPoint`);
/// - of a `LineString`: the `MultiPoint` of its two ends, empty if the line is closed;
/// - of a `MultiLineString`: the `MultiPoint` of the points that are an end of an odd number of lines
///   (the "mod-2" rule; a closed line has two ends in one point), in the order of their first occurrence
///   (PostGIS returns the same points in an order that depends on its hash table);
/// - of a `Polygon` or a `MultiPolygon`: the rings as a `LineString` if there is one ring, and
///   as a `MultiLineString` otherwise (PostGIS returns `GEOMETRYCOLLECTION EMPTY` for an empty `MultiPolygon`;
///   here it is an empty `MultiLineString`).
void boundary(const GeometryView & geometry, Geometry & result);

/// Twice the signed area of a ring, positive if the ring is clockwise. The ring is closed implicitly.
/// It is what decides the orientation in `isPolygonCW`, `forcePolygonCW` and the like: a ring of zero area is not clockwise.
Float64 ringSignedArea2(PointsView ring);

/// The ring is clockwise: its signed area is positive. A ring without area is not clockwise.
inline bool isRingClockwise(PointsView ring)
{
    return ringSignedArea2(ring) > 0;
}

/// `ST_IsPolygonCW`: all exterior rings are clockwise and all holes are not.
/// `ST_IsPolygonCCW`: all exterior rings are not clockwise and all holes are clockwise.
/// Both are true for a geometry without polygons. A ring without area is not clockwise.
bool isPolygonCW(const GeometryView & geometry);
bool isPolygonCCW(const GeometryView & geometry);

/// `ST_OrderingEquals`: the geometries are of the same type and have the same elements, rings and points in the same
/// order, the empty elements too (`MULTILINESTRING(EMPTY)` is not `MULTILINESTRING EMPTY`). Two empty geometries
/// of the same type are equal. The coordinates are compared as they are stored, so 0 and -0 are different,
/// as in PostGIS. `Ring` is a polygon of one ring.
bool orderingEquals(const GeometryView & first, const GeometryView & second);

/// `ST_Summary`: the text description of the structure, as PostGIS writes it for a geometry without Z, M,
/// a spatial reference identifier and a cached bounding box (the flags in the brackets are always empty:
/// PostGIS writes `[B]` for a geometry that it stores with a bounding box).
void summary(const GeometryView & geometry, String & result);


/** The dump functions. They are set-returning in PostGIS; here they return all elements at once.
  *
  * Every element has a path: a list of indexes that locates the element in the geometry, as in PostGIS. All paths
  * of one result have the same length, `path_length`, which depends on the type of the geometry, and they are stored
  * one after another in `paths`: the path of the element `i` is `paths[i * path_length]` ... `paths[(i + 1) * path_length - 1]`.
  */

/// Elements that are geometries.
struct GeometryDump
{
    /// The elements are the first `size` geometries; the rest is kept for its memory.
    Vector<Geometry> geometries;
    size_t size = 0;
    Vector<Int64> paths;
    size_t path_length = 0;

    void clear(size_t path_length_)
    {
        size = 0;
        paths.clear();
        path_length = path_length_;
    }

    /// The next element, to be filled.
    Geometry & next()
    {
        if (size == geometries.size())
        {
            /// The elements can be millions, and an array of them that is full moves all of them to its new memory.
            growIfFullWithInterrupt(geometries);
            geometries.emplace_back();
        }
        Geometry & res = geometries[size];
        ++size;
        return res;
    }

    [[nodiscard]] std::span<const Int64> path(size_t index) const
    {
        return std::span<const Int64>(paths.data() + index * path_length, path_length);
    }
};

/// Elements that are points (`points_per_element` is 1) or segments (2: the two ends).
struct PointDump
{
    Vector<Point> points;
    size_t points_per_element = 1;
    Vector<Int64> paths;
    size_t path_length = 0;

    void clear(size_t points_per_element_, size_t path_length_)
    {
        points.clear();
        paths.clear();
        points_per_element = points_per_element_;
        path_length = path_length_;
    }

    [[nodiscard]] size_t size() const { return points.size() / points_per_element; }

    [[nodiscard]] std::span<const Int64> path(size_t index) const
    {
        return std::span<const Int64>(paths.data() + index * path_length, path_length);
    }
};

/// `ST_Dump`: the elements of a multi-geometry, the empty ones too, with the path `{i}` (from 1).
/// A geometry of another type is returned as its only element with the empty path.
/// A geometry without points has no elements.
void dump(const GeometryView & geometry, GeometryDump & result);

/// `ST_DumpPoints`: all points. The path is `{point}` for a `Point` and a `LineString`, `{element, point}` for
/// a `MultiPoint` (the point is always 1) and a `MultiLineString`, `{ring, point}` for a `Polygon`,
/// `{polygon, ring, point}` for a `MultiPolygon`; all indexes are from 1.
void dumpPoints(const GeometryView & geometry, PointDump & result);

/// `ST_DumpRings`: the rings of a polygon as polygons without holes (of the type `Polygon`), with the path `{i}`:
/// 0 is the exterior ring. Throws an exception if the geometry is not a polygon (a `MultiPolygon` is not).
void dumpRings(const GeometryView & geometry, GeometryDump & result);

/// `ST_DumpSegments`: the segments of the lines and of the rings, two points each. The paths are as in `dumpPoints`
/// with the number of the segment instead of the point. Points have no segments.
void dumpSegments(const GeometryView & geometry, PointDump & result);

/// The dump functions as arrays of geometries without the paths, for the SQL functions: the elements of `dump`,
/// the points of `dumpPoints` as geometries of the type `Point`, the polygons of `dumpRings`, and the segments
/// of `dumpSegments` as geometries of the type `LineString` with two points.
void dumpAsArray(const GeometryView & geometry, Vector<Geometry> & result);
void dumpPointsAsArray(const GeometryView & geometry, Vector<Geometry> & result);
void dumpRingsAsArray(const GeometryView & geometry, Vector<Geometry> & result);
void dumpSegmentsAsArray(const GeometryView & geometry, Vector<Geometry> & result);


/// Building blocks for the functions that work on the structure of a geometry.

/// Calls `f(std::span<const Part> rings)` for every polygon of a `MultiPolygon`, a `Polygon` or a `Ring`.
/// A polygon without points is given as an empty list of rings.
template <typename F>
void forEachPolygon(const GeometryView & geometry, F && f)
{
    const std::span<const Part> parts = geometry.parts;
    /// The parts of a polygon are one polygon, whatever the marks say.
    const bool single = geometry.type != GeometryType::MultiPolygon;
    size_t begin = 0;
    while (begin < parts.size())
    {
        /// A geometry can have millions of polygons, and a polygon millions of rings.
        checkInterrupt();
        size_t end = begin + 1;
        while (end < parts.size() && (single || !parts[end].starts_polygon))
            ++end;
        checkInterruptAfterPass(end - begin);

        size_t point_count = 0;
        for (size_t i = begin; i < end; ++i)
            point_count += parts[i].size;

        f(point_count ? parts.subspan(begin, end - begin) : std::span<const Part>());
        begin = end;
    }
}

/// The number of elements of a multi-geometry as it is stored (an empty geometry of another type has no elements).
size_t elementCount(const GeometryView & geometry);

/// Adds the points of a ring to `result` as a closed line: the first point is repeated if the ring is not closed.
void addClosed(Geometry & result, PointsView ring);

}
