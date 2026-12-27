#pragma once

#include <Common/Geometry/Collection.h>
#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Noding.h>
#include <Common/Geometry/Types.h>

#include <memory>
#include <span>

/** Set operations on geometries of all types, as PostGIS computes them (`ST_Intersection`, `ST_Union`, `ST_Difference`,
  * `ST_SymDifference`, `ST_UnaryUnion`), and the building of polygons from closed curves by their winding numbers.
  *
  * The algorithm is OverlayNG of JTS (which GEOS, and so PostGIS, has a port of): the lines of both geometries are
  * noded (`Noding.h`), the pieces become the edges of a planar graph, every edge is labelled with the position
  * of its sides relative to both geometries, and the result is assembled from the edges that the operation selects.
  * `Overlay.h` is another thing: it reproduces Boost.Geometry for polygons only.
  *
  * Arguments. A geometry of any type: points, lines, polygons. The rings of polygons can have any direction and need
  * not be closed (the closing segment is implied). The coordinates must be finite (`BAD_ARGUMENTS` otherwise).
  * Polygons are expected to be valid in the sense of OGC; for invalid ones (rings that cross themselves or each other,
  * polygons of a multi-polygon that overlap) the result is either some geometry or the exception `BAD_ARGUMENTS`
  * that says what is wrong with the topology, as PostGIS has it ("TopologyException"). Lines can cross themselves.
  *
  * Result. `Point`, `MultiPoint`, `LineString`, `MultiLineString`, `Polygon` or `MultiPolygon`, never `Ring`:
  * a multi-geometry if there is more than one element. Polygons are valid, their rings are closed, exterior rings
  * are clockwise and holes are counterclockwise, without repeated points. Lines are cut at the points where more than
  * two of them meet, and are without repeated pieces. The elements, the rings and their points are in the order
  * of PostGIS, with the exceptions listed in the descriptions of the functions.
  *
  * A result with parts of different dimensions (PostGIS returns a `GEOMETRYCOLLECTION` then) is returned by the methods
  * that take `CollectionView` and write to `GeometryOrCollection`, see below. The methods that write to `Geometry`
  * are for the callers that have no use for such a result:
  * - the intersection is the parts of the highest dimension of it: two polygons that overlap and also touch each other
  *   along a line or in a point elsewhere give the overlap only; if they only touch, the result is the lines, and
  *   if there are no lines, the points (so it is not the "strict mode" of OverlayNG, which would drop these points);
  * - the union, the difference and the symmetric difference throw `NOT_IMPLEMENTED` if the result has parts
  *   of different dimensions (a polygon and a line outside of it), and return the result if it has not;
  * - a part of an area that collapses into a line (it happens with a precision grid) is not in the result
  *   of these three operations if the result has an area, and is never in the result of a union of one geometry.
  *
  * An empty result is an empty `Point`, `LineString` or `Polygon` according to the dimension that the result
  * of the operation has in general, as in PostGIS; an empty argument is treated as PostGIS treats it (see below).
  *
  * Robustness. The noding in floating point is checked; if it is not correct, the graph is not consistent or the area
  * of the result is impossible, the operation is repeated with the snapping noder with growing tolerances (five times,
  * from 1e-12 of the largest coordinate; its noding is not checked, as in PostGIS), and then with the snap-rounding
  * noder on a grid of 14 significant decimal digits (`OverlayNGRobust` of JTS). The operations do not loop or read out
  * of bounds on any input, and their recursion is bounded. Their memory is proportional to the size of the arguments
  * and to the number of the common points of their lines. The snap-rounding refuses (`TOO_LARGE_ARRAY_SIZE`) lines that
  * would get more than 16 million nodes and more than 64 nodes for a point and a common point: it happens when many long
  * lines are nearer to each other than the size of a cell of the grid (PostGIS computes such a case as long as
  * it has memory).
  *
  * Coordinates of all magnitudes are computed with the same precision: geometries with coordinates above about 1e77
  * or with all coordinates below about 1e-77, whose products overflow or lose their digits (PostGIS gives wrong
  * results and errors for them), are moved to the usual magnitudes by a power of two and back (`TopologyScaling.h`).
  */

namespace DB::Geo
{

enum class OverlayOperation : UInt8
{
    Intersection = 0,
    Union = 1,
    /// The part of the first geometry that is not in the second one.
    Difference = 2,
    SymDifference = 3,
};

enum class WindingRule : UInt8
{
    /// The winding number is not zero.
    NonZero,
    /// It is greater than zero.
    Positive,
    /// It is less than zero.
    Negative,
    /// It is odd.
    EvenOdd,
};

/** The operations as an object that keeps the memory of the intermediate data between calls: a caller that processes
  * many geometries should use one object for all of them. An object is used by one thread at a time.
  */
class OverlayEngine
{
public:
    OverlayEngine();
    ~OverlayEngine();

    OverlayEngine(const OverlayEngine &) = delete;
    OverlayEngine & operator=(const OverlayEngine &) = delete;

    /** `ST_Intersection`, `ST_Union`, `ST_Difference`, `ST_SymDifference` of two geometries.
      *
      * `grid_size` is the argument `gridSize` of these functions of PostGIS: if it is positive, all coordinates
      * of the result are multiples of it (the operation is computed with snap-rounding), and zero or a negative
      * number means full precision. The coordinates on the grid are bit for bit the numbers of PostGIS
      * (`NodingDetail::gridOfScale`): for a size up to one unit a coordinate is multiplied by the reciprocal of the size,
      * rounded (a half goes up) and divided by it, and for a larger size it is divided by the size, rounded and multiplied;
      * a reciprocal, or a size above one, that is an integer up to 1e-5 is taken as this integer, so that the grid
      * of the size 1e-9 has the numbers k / 1e9. The only difference: a negative coordinate that is rounded to zero
      * is zero here and a negative zero in PostGIS.
      *
      * Empty arguments, as in PostGIS: the intersection is the second argument if it is empty, otherwise the first one
      * (an empty geometry of that type); the difference with an empty argument is the first argument as it is;
      * the union and the symmetric difference with one empty argument are the other argument as it is (not even
      * rounded to the grid). The union and the symmetric difference of two geometries whose envelopes do not intersect
      * are, without a grid, the elements of both as they are, as in PostGIS.
      *
      * The points of a point-like result are in the order of PostGIS, except the intersection points of lines and
      * of boundaries that only touch each other: PostGIS lists them in the order of a hash table, and here
      * they go from the last one to the first one along the first geometry, which is the same in most cases.
      */
    void overlay(const GeometryView & a, const GeometryView & b, OverlayOperation operation, Float64 grid_size, Geometry & result);

    /** `ST_UnaryUnion`: the union of the elements of one geometry; `unionAll` is `ST_Union(geometry[])` and the
      * aggregate function: the union of several geometries.
      *
      * Points are returned without repetitions, in the order of their coordinates. Lines are noded and dissolved.
      * Polygons are united by a cascaded union: they are put into a tree by their envelopes and the union is computed
      * from the leaves up, so that a union of many polygons that overlap little takes O(n log n) operations on small
      * inputs instead of a growing result being cut by every polygon. A single polygon is returned as it is,
      * as PostGIS does. If the geometries are of different dimensions, the result is the union of all of them if
      * it is of one dimension (the lines are inside the polygons, the points are on the lines) and the exception
      * `NOT_IMPLEMENTED` otherwise.
      *
      * The order of the unions is the one of PostGIS (found by experiments with it): the polygons in the order of
      * the leaves of a sort-tile-recursive tree with ten polygons in a node are united by halves; so the polygons
      * of the result, their rings and their points are in the order of PostGIS, and the coordinates are the same.
      * The exception: when more than 16 polygons have envelopes with equal centers, PostGIS orders them with a sort
      * that is not stable, and here such polygons keep their order. Then the polygons and the first points of the rings
      * can be in another order, and, if computed intersection points come into play, some coordinates can differ
      * in the last digits.
      *
      * An empty geometry gives an empty geometry of the same type; several empty geometries give an empty `Point`,
      * `LineString` or `Polygon` by their highest dimension; no geometries at all give an empty `Point`
      * (PostGIS returns NULL).
      */
    void unaryUnion(const GeometryView & geometry, Float64 grid_size, Geometry & result);
    void unionAll(std::span<const GeometryView> geometries, Float64 grid_size, Geometry & result);

    /** The same operations for arguments that can be collections of geometries of different types, with all parts
      * of the result: it is a collection if it has parts of different dimensions, as in PostGIS.
      *
      * Two geometries that are not collections. The result of the operation as above, and with it:
      * - for the intersection, the lines along which the areas only touch and the points in which the lines or the areas
      *   only touch or cross, wherever no part of a higher dimension of the result is;
      * - for the union and the symmetric difference, the lines outside of the area and the points outside of both;
      * - the parts of the areas that collapse into lines on a precision grid.
      * The members of the collection are the polygons, then the lines, then the points, one by one. The union and
      * the symmetric difference of geometries whose envelopes do not intersect are the elements of the first one and then
      * of the second one, as they are.
      *
      * A collection whose members are all points or all lines is the multi-geometry of them (but the envelopes are
      * not looked at). Any other collection (it has a polygon, or members of different dimensions) is taken as three
      * geometries: the union of its polygons, the union of its lines and its distinct points, and so is the other
      * argument then; a part of a collection that is covered by a part of a higher dimension is as if it were not there.
      * The operation is computed for the pairs of these geometries, and its result is put together: the union of
      * the lines that are not in the area of the result, and the points that are neither on these lines nor in the area
      * (a point that was computed as an intersection of two lines is, as a rule, not exactly on a line). The members
      * are the points, then the lines, then the polygons, one by one; a result of one dimension is not a collection.
      * It is what PostGIS returns, up to the order of the members of one type and of the points in them, with one
      * exception: PostGIS loses the points and the lines of the second argument in the symmetric difference
      * of such collections, and here it is symmetric. A precision grid works with collections (PostGIS refuses it).
      *
      * An argument without points (a collection without members, or of empty members) is an empty argument, see above;
      * the result that is "an argument as it is" is the collection with its members.
      *
      * The union of the members of one collection, or of several geometries and collections: the points that are
      * not covered, then the polygons, then the lines outside of them.
      */
    void overlay(
        const CollectionView & a, const CollectionView & b, OverlayOperation operation, Float64 grid_size, GeometryOrCollection & result);
    void unaryUnion(const CollectionView & geometry, Float64 grid_size, GeometryOrCollection & result);
    void unionAll(std::span<const CollectionView> geometries, Float64 grid_size, GeometryOrCollection & result);

    /** The area bounded by closed curves, selected by the winding numbers. It is the tool for the operations that
      * produce raw, possibly self-intersecting outlines and need a valid polygon of them: the buffer (offset curves),
      * `ST_MakeValid`, the union of many polygons.
      *
      * Input. Every line of `curves` is a closed curve: its last point is equal to the first one (`BAD_ARGUMENTS`
      * otherwise), and it has no repeated points (as `SegmentStrings::add` makes it). The curves can cross and overlap
      * themselves and each other in any way, have repeated pieces and spikes; lines of less than three different
      * points are allowed and bound nothing. The tag of a curve is `group * 2 + reversed`: the curves belong to
      * groups, and a curve with `reversed` set counts as if it had the opposite direction. The groups are numbered
      * from zero without big gaps: the memory is proportional to the largest number of a group and to the number
      * of pairs (an edge of the noded curves, a group that passes along it). `result` is not a part of `curves`.
      *
      * Meaning. The curves are noded and cut the plane into faces. The winding number of a face for a group is how many
      * times the curves of the group go around a point of the face counterclockwise, minus how many times clockwise
      * (so a counterclockwise ring gives 1 inside of it, and a clockwise one gives -1). A face is selected if
      * the winding number of at least one group satisfies the rule. So with one group for everything and
      * `EvenOdd` the result is what the rings of a polygon enclose by the parity rule; with a group per polygon
      * (the holes with the direction opposite to the one of the exterior ring) and `NonZero` it is the union of
      * the polygons, whatever their directions are; and with one group and `Positive` it is what the curves go around
      * counterclockwise more times than clockwise, which is the union of rings that are all counterclockwise, and
      * the outline of a buffer of curves that have their inside on the left.
      *
      * Output. `result` is a `Polygon`, a `MultiPolygon` or an empty `Polygon`: the union of the selected faces as valid
      * polygons. Rings are closed, exterior rings are clockwise, holes are counterclockwise and are assigned to
      * the polygons they are in; faces that share an edge are merged; a ring does not touch itself (a polygon whose
      * boundary touches itself in a point gets a hole or becomes two polygons, as in OverlayNG); no repeated points;
      * no spikes and no zero-width parts (an edge with the same face on both sides is not in the result). The points
      * where the input curves meet stay in the rings as vertices, even if the ring goes straight through them.
      * The only exception is coordinates in the range of the denormal numbers, where computed points are rounded
      * to numbers that can be equal (see `TopologyScaling.h`): then a ring can have repeated points or no area.
      * The order of the polygons and the first points of the rings follow the order of the curves.
      *
      * Robustness. As for the overlay: the coordinates of the result are the coordinates of the input and
      * the intersection points computed in floating point, unless the checks of the noding and of the graph fail;
      * then the curves are snapped with a tolerance from 1e-12 of the largest coordinate up, and in the last resort
      * rounded to a grid of 14 significant digits. Throws `BAD_ARGUMENTS` if all of that fails, which is not known
      * to happen.
      */
    void polygonsByWinding(const SegmentStrings & curves, WindingRule rule, Geometry & result);

    /// The same for the rings of an areal geometry (all in one group, with the directions they have) or the closed
    /// lines of a linear geometry.
    void polygonsByWinding(const GeometryView & geometry, WindingRule rule, Geometry & result);

    /** `ST_ReducePrecision`: the geometry with all coordinates rounded to the multiples of `grid_size`.
      * Points are rounded (equal points stay, as in PostGIS); lines are rounded, their repeated points are removed, and
      * lines that collapse are dropped (the lines are not noded); polygons are rebuilt by snap-rounding, so that
      * the result is valid: the parts that collapse disappear, a polygon can split. The type of the geometry is kept
      * (a `MultiPolygon` of one polygon stays a `MultiPolygon`; a `Ring` becomes a `Polygon`). A zero grid size leaves
      * the geometry as it is, and a negative one is taken without its sign, as in PostGIS.
      */
    void reducePrecision(const GeometryView & geometry, Float64 grid_size, Geometry & result);

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

/// The same as functions, for a single call.

inline void overlay(const GeometryView & a, const GeometryView & b, OverlayOperation operation, Geometry & result)
{
    OverlayEngine().overlay(a, b, operation, 0, result);
}

inline void overlay(const GeometryView & a, const GeometryView & b, OverlayOperation operation, Float64 grid_size, Geometry & result)
{
    OverlayEngine().overlay(a, b, operation, grid_size, result);
}

inline void unaryUnion(const GeometryView & geometry, Geometry & result)
{
    OverlayEngine().unaryUnion(geometry, 0, result);
}

inline void unaryUnion(const GeometryView & geometry, Float64 grid_size, Geometry & result)
{
    OverlayEngine().unaryUnion(geometry, grid_size, result);
}

inline void unionAll(std::span<const GeometryView> geometries, Geometry & result)
{
    OverlayEngine().unionAll(geometries, 0, result);
}

inline void unionAll(std::span<const GeometryView> geometries, Float64 grid_size, Geometry & result)
{
    OverlayEngine().unionAll(geometries, grid_size, result);
}

inline void polygonsByWinding(const SegmentStrings & curves, WindingRule rule, Geometry & result)
{
    OverlayEngine().polygonsByWinding(curves, rule, result);
}

inline void reducePrecision(const GeometryView & geometry, Float64 grid_size, Geometry & result)
{
    OverlayEngine().reducePrecision(geometry, grid_size, result);
}

}
