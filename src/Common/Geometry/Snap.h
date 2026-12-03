#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Types.h>

/** `ST_Snap` of PostGIS: moves the vertices and the segments of a geometry to the vertices of another one.
  *
  * The snap points are the distinct vertices of the reference geometry in the order of their first occurrence.
  * Every sequence of points of the input (a point, a line, a ring) is processed on its own, in two passes:
  *
  * 1. Vertices. For every snap point in turn, the closest vertex of the sequence that is closer than the tolerance
  *    is moved to the snap point (the first of equally close ones; nothing if a vertex is at the snap point already).
  *    So a vertex can be moved several times, and it ends at the last snap point that took it.
  * 2. Segments. For every snap point in turn that is not a vertex of the sequence, the closest segment
  *    that is closer than the tolerance (the first of equally close ones) gets the snap point as a new vertex.
  *    If the closest point of the segment is its end, the snap point takes the place of this vertex, and the vertex
  *    is inserted next to it, on the side where it is closer to the new segment (or before the start or after the end
  *    of an open line).
  *
  * A closed line is processed as a ring: its end point follows its first point.
  *
  * The method is the one of the JTS Topology Suite (`GeometrySnapper`, `LineStringSnapper`) with the differences
  * of the implementation that PostGIS uses, which were found by experiments, so the results are the same vertex
  * for vertex. The result can be invalid (rings can cross after snapping), as in PostGIS.
  *
  * The comparisons with the tolerance are strict, so nothing is snapped with a tolerance that is zero or negative.
  * With the tolerance `NaN` everything is snapped, as with infinity.
  *
  * The result has the type of the input, but the empty elements of a multi-geometry are removed, and a multi-geometry
  * of one element becomes the element. An empty geometry is returned as it is.
  */

namespace DB::Geo
{

/// `ST_Snap(input, reference, tolerance)`.
void snap(const GeometryView & input, const GeometryView & reference, Float64 tolerance, Geometry & result);

}
