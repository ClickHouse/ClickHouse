#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Types.h>

/** `ST_LineMerge` of PostGIS: sews the lines that touch at their end points into longer lines.
  *
  * The lines are the lines of a `LineString` or a `MultiLineString` and the rings of polygons. They are the edges
  * of a graph whose nodes are their end points (the points inside a line are not looked at, so lines that cross
  * are not split). A chain of lines through nodes of degree two becomes one line; at a node where three or more lines
  * meet all of them end. The method is the one of the JTS Topology Suite (`LineMerger`), and the order of the lines
  * of the result and their directions are the same as in PostGIS:
  * - first the chains that start at the nodes where chains cannot pass through (in the order of the nodes by `x`,
  *   then `y`, and of the lines around a node counterclockwise from the positive direction of the `x` axis),
  *   then the closed chains (rings);
  * - a chain has the direction of the majority of its lines, and of its first line if they are equal in number.
  * Repeated points are removed from the lines of the result; a line of one distinct point is skipped.
  *
  * The result is a `LineString` if there is one line, otherwise a `MultiLineString`. If there are no lines
  * (for a geometry of points too), it is an empty `MultiLineString`, where PostGIS returns `GEOMETRYCOLLECTION EMPTY`.
  * An empty geometry is returned as it is.
  */

namespace DB::Geo
{

/// `ST_LineMerge(geometry)`.
void lineMerge(const GeometryView & geometry, Geometry & result);

/// `ST_LineMerge(geometry, directed)`: with `directed` the lines are not reversed, so a chain passes through a node
/// only from the end of one line to the start of another one, and the chains start with the lines that go out of
/// their nodes.
void lineMergeDirected(const GeometryView & geometry, bool directed, Geometry & result);

}
