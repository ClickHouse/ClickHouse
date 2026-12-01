#pragma once

#include <Common/Geometry/OverlayTypes.h>

/** The first stage of the overlay of two areal geometries: the turns, i.e. the points where the boundaries meet,
  * with the operations that say which boundary to follow after each of them.
  *
  * The turns are the same, and in the same order, as Boost.Geometry finds them:
  * the later stages depend on every bit of them and on their order.
  *
  * The functions are defined for the coordinate system `Cartesian`.
  */

namespace DB::Geo
{

/// Appends to `turns` the turns between the rings of two geometries: the same turns, in the same order, as
/// `boost::geometry::get_turns` with the policy `assign_policy_only_start_turns` gives for two geometries of the same kind.
/// The geometries are the sources 0 and 1 of the segment identifiers. With `reverse1` (`reverse2`) the rings
/// of the geometry are read backwards, and the segment indexes refer to the reversed rings.
template <typename CS>
void getTurns(const ArealGeometry & geometry1, const ArealGeometry & geometry2, bool reverse1, bool reverse2, Turns & turns);

/// The same with explicit sources: the first operation of every turn is on a segment of `geometry1` and gets
/// `source_index1`, the second one is on a segment of `geometry2` and gets `source_index2`.
///
/// It is needed to reproduce `boost::geometry::get_turns` for geometries of different kinds. When the first
/// geometry is a multi-polygon and the second one is a polygon, or the first one is a ring and the second one is
/// a polygon or a multi-polygon, Boost.Geometry finds the turns with the geometries swapped, each keeping its source
/// index: `get_turns<Reverse1, Reverse2>(a, b)` is then `getTurns<CS>(b, 1, reverse2, a, 0, reverse1, turns)`.
/// The swap changes the order of the turns and the order of the two operations in every turn.
template <typename CS>
void getTurns(
    const ArealGeometry & geometry1, Int32 source_index1, bool reverse1,
    const ArealGeometry & geometry2, Int32 source_index2, bool reverse2,
    Turns & turns);

/// Appends the turns of a geometry with itself (between its different rings, and between the parts of one ring):
/// the same as `boost::geometry::detail::self_get_turn_points::self_turns` with the policy `assign_policy_only_start_turns`.
/// Both segment identifiers of the turns get `source_index`.
template <typename CS>
void getSelfTurns(const ArealGeometry & geometry, bool reverse, Int32 source_index, Turns & turns);

}
