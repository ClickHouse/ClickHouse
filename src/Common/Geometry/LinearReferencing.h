#pragma once

#include <Common/Geometry/Geometry.h>

#include <optional>

/** Positions along a line as fractions of its length, in the plane, with the behaviour of PostGIS 3.7:
  * `ST_LineInterpolatePoint`, `ST_LineInterpolatePoints`, `ST_LineLocatePoint`, `ST_LineSubstring`.
  *
  * A fraction is from 0 (the first point of the line) to 1 (the last one). The functions throw an exception
  * with the code `BAD_ARGUMENTS`, as PostGIS reports an error, if a fraction is outside of [0, 1] (or is NaN:
  * PostGIS takes NaN for 1 or returns an empty point), and if the geometry is not a `LineString`
  * (`lineSubstring` also takes a `MultiLineString`).
  *
  * The point at a fraction is calculated as PostGIS does: the segment that contains the fraction is found by the
  * fractions of the length that the segments take, and the point divides the segment in the ratio of what is left
  * of the fraction to the fraction of the segment.
  */

namespace DB::Geo
{

/// `ST_LineInterpolatePoint`: the point at the fraction of the length of the line.
/// Returns false if the line is empty (PostGIS returns an empty point).
bool lineInterpolatePoint(const GeometryView & line, Float64 fraction, Point & result);

/// `ST_LineInterpolatePoints`: the points at `fraction`, `2 * fraction` and so on up to the end of the line
/// (`floor(1 / fraction)` points; the fractions are added up one by one, as PostGIS does), or only the first of them
/// if `repeat` is false or `fraction` is 0. The result is a `Point` if there is one point (without points if the line
/// is empty), otherwise a `MultiPoint`.
///
/// For a line of zero length all points are its first point (PostGIS returns uninitialized coordinates).
/// Throws an exception if there are too many points.
void lineInterpolatePoints(const GeometryView & line, Float64 fraction, bool repeat, Geometry & result);

/// The same with `repeat` = true, the default of PostGIS.
void lineInterpolatePoints(const GeometryView & line, Float64 fraction, Geometry & result);

/// `ST_LineLocatePoint`: the fraction of the length of the line at which the point of the line that is the nearest
/// to `point` is (the first of them, if there are several). 0 for an empty line, as in PostGIS;
/// NULL for an empty point (PostGIS returns an uninitialized number).
/// For a line of zero length: 1 if it has two points, otherwise 0, as in PostGIS.
/// Throws an exception if `line` is not a `LineString` or `point` is not a `Point`.
std::optional<Float64> lineLocatePoint(const GeometryView & line, const GeometryView & point);

/// `ST_LineSubstring`: the part of the line between the fractions `from` and `to`: a `LineString`
/// (points that repeat the previous one are left out), or a `Point` if `from` = `to` or the part has no length.
/// Returns false (NULL) if the line is empty. Throws an exception if `from` > `to`.
///
/// For a `MultiLineString` the fractions are of the total length, and the result is a `MultiLineString` of the parts
/// of the lines that the range covers. PostGIS also returns the points where the range only touches the end of a line,
/// in a collection with the lines; the result is not a collection here, so such points are left out, unless there is
/// nothing else: then the result is the first of them, a `Point`.
bool lineSubstring(const GeometryView & line, Float64 from, Float64 to, Geometry & result);

}
