#pragma once

#include <Common/Geometry/OverlayTypes.h>

namespace DB::Geo
{

/** The second stage of the overlay of two areal geometries: prepares the turns for the traversal.
  *
  * - Turns at the same location (within a tolerance) are joined in clusters; `clusters` is filled, and the turns
  *   of a cluster get its id and, at the end, the same point.
  * - Turns that the traversal must not see are marked as `discarded`: duplicates, turns of no use for the type
  *   of the overlay, turns of a geometry with itself that lie inside (for a union) or outside (otherwise)
  *   the other geometry.
  * - Every operation learns the next turn on its ring (`travels_to_ip_index`, `travels_to_vertex_index`).
  * - Every operation learns how many of the input polygons lie on its left and on its right (`count_left`, ...);
  *   for the turns of a cluster this is found by sorting the segments that meet in the cluster around its point
  *   (`rank`, `open_count` of the cluster).
  * - Operations that continue along the same line learn how far it stays the same and where it turns then
  *   (`ahead_distance_of_side_change`, `ahead_side`).
  *
  * It does what Boost.Geometry does between getting the turns and traversing them (`handle_colocations`,
  * `enrich_discard_turns`, `enrich_turns`, `colocate_clusters`, `assign_side_counts`, `get_properties_ahead`)
  * and gives the same result: every field of every turn, the ids of the clusters and their turns.
  *
  * `reverse1`, `reverse2`: the segment indices of the turns refer to the rings of the geometry read backwards
  * (the second geometry of a difference).
  *
  * It is defined for the coordinate systems `Cartesian` and `Spherical`.
  */
template <typename CS>
void enrichTurns(OverlayType type, const ArealGeometry & geometry1, const ArealGeometry & geometry2,
    bool reverse1, bool reverse2, Turns & turns, TurnClusters & clusters);

}
