#pragma once

#include <Common/Geometry/Geometry.h>

#include <string_view>

/** Editors of geometries: the functions of PostGIS that change the points or the structure of a geometry
  * (`ST_AddPoint`, `ST_Reverse`, `ST_ForcePolygonCW`, `ST_Multi`, `ST_Normalize`, `ST_RemoveRepeatedPoints`,
  * `ST_Segmentize`, `ST_SnapToGrid` and so on).
  *
  * Every function returns what PostGIS 3.7 returns for the same geometry, with the conventions of `Accessors.h`:
  *
  * - NULL of PostGIS is `false`; an error of PostGIS is an exception with the code `BAD_ARGUMENTS`.
  * - The geometries are not collections of geometries of different types: these are the business of `Collections.h`.
  *   Where PostGIS returns `GEOMETRYCOLLECTION EMPTY` for a geometry that is not a collection, the result is an empty
  *   geometry of the type that is said at the function.
  * - `Ring` is a polygon without holes, and `Box` is a ring. A function that returns its argument with other points
  *   keeps the type `Ring` (a `Box` becomes a `Ring`).
  * - Coordinates can be NaN or infinite; nothing is checked. A point of a `MultiPoint` whose coordinates are NaN
  *   is a point like any other (PostGIS has empty points inside a `MULTIPOINT`, and some of its functions drop them).
  * - A ring can be not closed. The functions do with its points what they do with the points of a closed ring;
  *   where it matters, it is said at the function.
  * - An element of a multi-geometry can be empty (`MULTILINESTRING(EMPTY, (0 0, 1 1))`). Some functions of PostGIS
  *   raise an error for such a geometry (`ST_Segmentize`); here an empty element stays an empty element.
  *
  * The formulas are the ones of PostGIS, but they are calculated without fused multiply-add: a build of PostGIS
  * that contracts `a * b + c` (GCC does it by default on AArch64) can give another last bit in `lineExtend`
  * and in `snapToGrid` with a size of the cells that is not less than 1.
  */

namespace DB::Geo
{

/// `ST_AddPoint(line, point)`: the line with the point added to its end. Throws an exception if `line` is not
/// a `LineString` or `point` is not a `Point`. An empty point adds nothing.
void addPoint(const GeometryView & line, const GeometryView & point, Geometry & result);

/// `ST_AddPoint(line, point, position)`: the point is inserted before the point `position` (from 0);
/// -1 and the number of points of the line both mean the end. Throws an exception for any other position,
/// unless the point is empty: then the line is returned as it is, as PostGIS does.
void addPointAt(const GeometryView & line, const GeometryView & point, Int64 position, Geometry & result);

/// `ST_RemovePoint(line, index)`: the line without the point `index` (from 0). Throws an exception if `line` is not
/// a `LineString`, if it has less than 3 points, or if there is no such point.
void removePoint(const GeometryView & line, Int64 index, Geometry & result);

/// `ST_SetPoint(line, index, point)`: the line with the point `index` (from 0) replaced. A negative index counts
/// from the end: -1 is the last point. Throws an exception if `line` is not a `LineString`, `point` is not a `Point`
/// or is empty, or there is no such point.
void setPoint(const GeometryView & line, Int64 index, const GeometryView & point, Geometry & result);

/// `ST_Reverse`: the points of every line and of every ring in the opposite order. The order of the lines, the rings,
/// the polygons and of the points of a `MultiPoint` is not changed.
void reverse(const GeometryView & geometry, Geometry & result);

/// `ST_ForcePolygonCW`: the exterior rings are made clockwise and the holes counterclockwise, by reversing the rings
/// that go the other way. `ST_ForcePolygonCCW`: the opposite. `ST_ForceRHR` is `ST_ForcePolygonCW`.
/// A ring without area is not clockwise (see `isRingClockwise`): it is reversed where a clockwise ring is wanted.
/// The geometries that are not polygons are returned as they are.
void forcePolygonCW(const GeometryView & geometry, Geometry & result);
void forcePolygonCCW(const GeometryView & geometry, Geometry & result);
void forceRHR(const GeometryView & geometry, Geometry & result);

/// `ST_Multi`: a `Point` as a `MultiPoint`, a `LineString` as a `MultiLineString`, a polygon as a `MultiPolygon`
/// of one element; an empty geometry as an empty multi-geometry without elements. A multi-geometry is returned as it is.
void multi(const GeometryView & geometry, Geometry & result);

/// `ST_CollectionExtract(geometry)`: for a multi-geometry, it without its empty elements; the other geometries
/// are returned as they are. (PostGIS returns `GEOMETRYCOLLECTION EMPTY` for a multi-geometry without points;
/// here it is the empty multi-geometry of the same type.)
void collectionExtract(const GeometryView & geometry, Geometry & result);

/// `ST_CollectionExtract(geometry, type)`: `type` is 1 for points, 2 for lines, 3 for polygons, and 0 for the form
/// without the type; an exception is thrown otherwise. If the geometry is of the type, the result is
/// `collectionExtract(geometry)`; if not, the empty geometry of the type: the single one for a single geometry
/// (`POINT EMPTY`, `LINESTRING EMPTY`, `POLYGON EMPTY`), the multi one for a multi-geometry.
void collectionExtractType(const GeometryView & geometry, Int64 type, Geometry & result);

/// `ST_CollectionHomogenize`: a multi-geometry of one element as this element (`MULTIPOINT((1 2))` is `POINT(1 2)`);
/// a geometry without points as the empty geometry of its type without elements; everything else as it is.
void collectionHomogenize(const GeometryView & geometry, Geometry & result);

/// `ST_Normalize`: the canonical form of GEOS, in which geometries that differ by the order of the elements, by the
/// direction of the lines or by the starting points of the rings are equal.
/// - A `LineString` that is not closed is reversed if that makes its points less in the lexicographic order:
///   the first pair of points at the same distance from both ends that are different decides.
/// - A ring of a polygon starts from its least point (by `x`, then by `y`); the exterior ring is made clockwise
///   and a hole counterclockwise. The holes are put in the descending order.
/// - A closed `LineString` is normalized as a ring that is made clockwise.
/// - The elements of a multi-geometry are normalized and put in the descending order; the empty ones are the last.
/// - The points of a `MultiPoint` are put in the descending order.
/// Of two lines or two rings the one with more points is greater; with the same number of points they are compared
/// point by point. Of two polygons the one with the greater exterior ring is greater, then the one with more holes,
/// then they are compared hole by hole.
///
/// The orientation of a ring is found as GEOS finds it: by the angle at its highest point, computed exactly, on the
/// ring as it is given. A ring where it is not defined (less than three different points, or a spike at the top) is
/// not counterclockwise; for a ring that intersects itself the answer depends on the point it starts from, so such
/// rings that differ only by the starting point may not become equal (in GEOS too).
/// When GEOS reverses a ring of a polygon that ends with two points equal to its first point, it loses one of them;
/// so it is here. NaN is put after all numbers. A ring that is not closed is processed as if it were, and is left
/// not closed.
void normalize(const GeometryView & geometry, Geometry & result);

/// `ST_RemoveRepeatedPoints(geometry)`: the lines and the rings without the points that are equal to the previous one,
/// and a `MultiPoint` without the points that are equal to another one (it is `removeRepeatedPointsWithTolerance`
/// with a tolerance of zero). A line keeps at least 2 points and a ring at least 4: the points are not removed
/// if that would leave less. Only the coordinates of the points are compared: the coordinates can be any numbers.
///
/// If a point of a `MultiPoint` is removed, the rest are sorted by `x`, then by `y` (PostGIS does that); if nothing
/// is removed, the order is kept. The empty elements of a `MultiLineString` are removed; the empty elements of
/// a `MultiPolygon` are removed only if a point is removed (PostGIS does that too).
void removeRepeatedPoints(const GeometryView & geometry, Geometry & result);

/// `ST_RemoveRepeatedPoints(geometry, tolerance)`: also the points that are within the distance `tolerance` of the last
/// point that is kept. The first and the last points of a line or of a ring are always kept: if the point kept before
/// the last one is within the tolerance of the last one, it is removed instead.
/// For the lines and the rings, a tolerance that is not positive is no tolerance: only equal points are removed.
///
/// In a `MultiPoint`, the points are taken in the order of `y` (the ones with equal `y` in the order they are in),
/// and a point is removed if it is within the tolerance of a point that is kept and whose `y` is less by no more than
/// the tolerance; then the same is done with the rest in the order of `x`, as in PostGIS. The distances are compared
/// by their squares. With a tolerance of zero only the points that are equal to another one are removed, while
/// PostGIS removes a point that is closer than 1e-162 to another one too: the square of such a distance is zero.
/// A `MultiPoint` is returned as it is if the tolerance is negative or NaN.
/// A point with a coordinate that is not finite is not near any other point.
void removeRepeatedPointsWithTolerance(const GeometryView & geometry, Float64 tolerance, Geometry & result);

/// The most points that `segmentize` makes.
inline constexpr UInt64 max_segmentize_points = 1ULL << 26;

/// `ST_Segmentize(geometry, max_segment_length)`: every segment of the lines and of the rings that is longer than
/// `max_segment_length` is split into the least number of equal parts that are not longer. The points that are equal
/// to the previous one are removed on the way, as PostGIS does (a line of two equal points is kept; a line
/// of three equal points becomes a line of one point).
///
/// Points are returned as they are. For the other types (also for the empty ones) it throws an exception
/// if `max_segment_length` is zero or negative; NaN splits nothing. NULL (false) if a segment has to be split
/// into 2^31 - 1 parts or more, as in PostGIS. Throws the exception `TOO_LARGE_ARRAY_SIZE` if the result would
/// have more than `max_segmentize_points` points (PostGIS fails to allocate memory at about that size).
bool segmentize(const GeometryView & geometry, Float64 max_segment_length, Geometry & result);

/// `ST_SnapToGrid(geometry, size)`, `ST_SnapToGrid(geometry, size_x, size_y)` and
/// `ST_SnapToGrid(geometry, origin_x, origin_y, size_x, size_y)`: every coordinate is moved to the nearest
/// node of the grid `origin + k * size` (a half goes to the even `k`). A coordinate whose size is zero, negative
/// or NaN is not changed.
///
/// PostGIS avoids the errors of decimal sizes: if the size is less than 1, the coordinate is multiplied by `1 / size`,
/// rounded and divided back, and `1 / size` is taken as a whole number if it is within 1e-6 of one
/// (so a size of 0.001 is exactly a thousandth); a size that is not less than 1 is taken as a whole number
/// if it is within 1e-6 of one. The same is done here.
///
/// Then the points of the lines and of the rings that are equal to the previous one are removed, and what collapsed
/// is removed: a line with less than 2 points, a ring with less than 4 points, a polygon whose exterior ring collapsed,
/// the empty elements of a multi-geometry. A `LineString` or a polygon that collapsed is an empty one.
/// The points of a `MultiPoint` are all kept. A geometry without points, and any geometry if both sizes are zero,
/// is returned as it is.
void snapToGrid(const GeometryView & geometry, Float64 size, Geometry & result);
void snapToGridXY(const GeometryView & geometry, Float64 size_x, Float64 size_y, Geometry & result);
void snapToGridWithOrigin(
    const GeometryView & geometry, Float64 origin_x, Float64 origin_y, Float64 size_x, Float64 size_y, Geometry & result);

/// `ST_SnapToGrid(geometry, origin, size_x, size_y, size_z, size_m)`: the origin of the grid is a point. There are no
/// Z and M coordinates, so `size_z` and `size_m` are not used. A geometry without points is returned as it is;
/// otherwise it throws an exception if `origin` is not a `Point` or is empty (PostGIS reads garbage for an empty point).
void snapToGridWithOriginPoint(
    const GeometryView & geometry, const GeometryView & origin,
    Float64 size_x, Float64 size_y, Float64 size_z, Float64 size_m, Geometry & result);

/// `ST_FlipCoordinates`: `x` and `y` of every point are swapped.
void flipCoordinates(const GeometryView & geometry, Geometry & result);

/// `ST_SwapOrdinates(geometry, ordinates)`: `ordinates` is two letters, the names of the ordinates to swap.
/// There are only `x` and `y` (in any case): `xy` and `yx` swap them, `xx` and `yy` change nothing.
/// Throws an exception for anything else (PostGIS also has `z` and `m`, and raises an error if the geometry
/// does not have them).
void swapOrdinates(const GeometryView & geometry, std::string_view ordinates, Geometry & result);

/// `ST_Scroll(line, point)`: the closed line that starts and ends in another of its points: the first one
/// that is equal to `point`. Throws an exception if `line` is not a `LineString`, is empty or is not closed,
/// if `point` is not a `Point` or is empty, or if it is not a point of the line.
void scroll(const GeometryView & line, const GeometryView & point, Geometry & result);

/// `ST_QuantizeCoordinates(geometry, precision)` and `ST_QuantizeCoordinates(geometry, precision_x, precision_y)`:
/// the low bits of the coordinates that are not needed to keep `precision` decimal digits after the point are set
/// to zero, so that the coordinates compress better. A coordinate keeps `e + d` bits of its mantissa after the
/// leading one (at least 1, at most all 52), where `e` is the number of binary digits of its whole part (the exponent
/// of `frexp`; for a subnormal number, that of the least normal number) and `d` is the number of bits for `precision`
/// decimal digits: about `precision * log2(10)`, exactly as PostGIS counts it. The precision can be negative.
/// Nothing else is changed: the points that become equal are kept.
void quantizeCoordinates(const GeometryView & geometry, Int64 precision, Geometry & result);
void quantizeCoordinatesXY(const GeometryView & geometry, Int64 precision_x, Int64 precision_y, Geometry & result);

/// `ST_ShiftLongitude`: a negative `x` is increased by 360, and an `x` greater than 180 is decreased by 360:
/// longitudes from -180 to 180 become longitudes from 0 to 360, and back.
void shiftLongitude(const GeometryView & geometry, Geometry & result);

/// `ST_LineExtend(line, distance_forward)` and `ST_LineExtend(line, distance_forward, distance_backward)`:
/// the line with a point added after its end, at the distance `distance_forward` on the continuation of its last
/// segment, and a point added before its start, at `distance_backward` on the continuation of its first segment
/// (the segments of zero length at the ends are skipped). A distance that is zero or NaN adds nothing.
/// A line of zero length is returned as it is, whatever the distances are.
///
/// NULL (false) for an empty line. Throws an exception if `line` is not a `LineString` or a distance is negative.
bool lineExtend(const GeometryView & line, Float64 distance_forward, Geometry & result);
bool lineExtendBoth(const GeometryView & line, Float64 distance_forward, Float64 distance_backward, Geometry & result);

/// `ST_RemoveSmallParts(geometry, min_size_x, min_size_y)`: the geometry without the lines and the rings whose
/// bounding box is narrower than `min_size_x` or lower than `min_size_y` (a size that is not positive is not checked).
/// A polygon whose exterior ring is removed is removed with its holes. The empty elements of a multi-geometry
/// are removed too; a `LineString` or a polygon that is removed is an empty one. Points are never removed.
/// If both sizes are not positive, the geometry is returned as it is.
void removeSmallParts(const GeometryView & geometry, Float64 min_size_x, Float64 min_size_y, Geometry & result);

}
