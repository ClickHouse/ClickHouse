#pragma once

#include <Common/Geometry/Collection.h>
#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Types.h>

namespace DB::Geo
{

/** `ST_SimplifyPreserveTopology`: the Douglas-Peucker simplification of the lines and of the rings of a geometry
  * where a section of a line is replaced by a straight segment only if that does not change the topology:
  * the segment must not cross the other linework of the geometry (the lines that are not simplified yet, the segments
  * that are already made), and no other line or ring may get to the other side of the line.
  *
  * The algorithm and its results are the ones of PostGIS (GEOS, `TopologyPreservingSimplifier` of JTS):
  * - The lines and the rings are simplified one after another in the order of the geometry, every one from its
  *   first point. A point is kept if its distance from the segment that replaces it is greater than `tolerance`.
  * - A line keeps its two ends, and a closed line (a ring, or a line whose last point is equal to the first one)
  *   keeps at least four points, so a ring never collapses. The first point of a ring of a polygon is removed
  *   in the end if the ring stays within the tolerance and valid without it; the ring then starts from the point
  *   before it. A closed `LineString` keeps its first point.
  * - Points and multi-points are returned as they are.
  * - The rings are not reoriented and not reordered: the result has the structure and the orientation of the input.
  * - The empty members of a multi-geometry are dropped, and a multi-geometry of one member becomes the member
  *   (`MULTILINESTRING((0 0,1 1))` gives a `LineString`, a `MultiPoint` of one point gives a `Point`).
  *   An empty geometry is returned as it is. A polygon whose exterior ring is empty is empty.
  *
  * `tolerance` must not be negative (the exception `BAD_ARGUMENTS`, unless the geometry is empty); NaN works as
  * infinity, except that the first point of a ring is then never removed.
  *
  * If the coordinates are so large that the squares of their differences overflow (about 1e154), the distances
  * from the points of a section to its segment are not numbers, and such a section is left as it is.
  *
  * The input may be invalid (rings that cross themselves, repeated points and so on): the result is then defined
  * by the algorithm, and the function always terminates. A ring that is not closed is simplified as a line.
  * The crossing tests are exact (`sideExact`) while the coordinates are in its range (magnitudes up to 2^505).
  *
  * The crossing tests use a spatial index, so the time is that of the Douglas-Peucker algorithm (`n log n` usually,
  * `n^2` in the worst case, as in PostGIS) unless a large part of the geometry is inside the bounding boxes of
  * the candidate segments.
  *
  * `result` must not be the storage of the points of `geometry`.
  */
void simplifyPreserveTopology(const GeometryView & geometry, Float64 tolerance, Geometry & result);

/// The same for a geometry that can be a collection. The lines and the rings of all the members of a collection
/// are simplified together, in the order of the members: a segment that replaces a section of a line of one member
/// does not cross a line or a ring of another member, and no member gets to the other side of a line, as in PostGIS.
/// The result is the collection of the simplified members, each as `simplifyPreserveTopology` returns a geometry
/// (a multi-geometry of one element as the element). The members that are points are as they were. The empty members
/// are dropped, but a collection without points is returned as it is.
void simplifyPreserveTopologyOfCollection(const CollectionView & geometry, Float64 tolerance, GeometryOrCollection & result);

}
