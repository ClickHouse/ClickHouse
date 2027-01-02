#pragma once

#include <Common/Geometry/Types.h>

/** Simplicity of geometries, as `ST_IsSimple` and `ST_IsRing` of PostGIS decide it (`IsSimpleOp` of JTS).
  *
  * A geometry is simple if it does not pass twice through a point, except where OGC SFS allows it:
  * - a set of points: no point is repeated;
  * - lines (all lines of a `MultiLineString` together): the lines meet themselves and each other only in the ends
  *   of lines, and an end of a closed line counts as its interior point, so that a closed line is simple itself
  *   but nothing else may touch it in its end;
  * - polygons: every ring is checked on its own as a closed line (rings may touch each other; the validity
  *   of a polygon is another question, see `Validity.h`).
  *
  * Repeated points do not make a geometry non-simple. An empty geometry is simple. A line whose points all coincide
  * is skipped. The decisions are exact (`RelationExact.h`), and the pairs of segments to compare are found
  * with an index of the segments (`RelationIndex.h`).
  */

namespace DB::Geo
{

class RelationWorkspace;

/// `ST_IsSimple`. With a workspace (`Relation.h`) that is passed to many calls, the calls do not allocate memory.
bool isSimple(const GeometryView & geometry);
bool isSimple(const GeometryView & geometry, RelationWorkspace & workspace);

/// `ST_IsRing`: the line is closed and simple. False for an empty geometry of any type; an exception for a geometry
/// that is not empty and is not a `LineString`, as in PostGIS.
bool isRing(const GeometryView & geometry);
bool isRing(const GeometryView & geometry, RelationWorkspace & workspace);

}
