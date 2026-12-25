#pragma once

#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/TraverseScratch.h>
#include <Common/Geometry/Types.h>

#include <span>

namespace DB
{
struct CancellationBudget;
}

namespace DB::Geo::Detail
{

/// What the turns tell about a ring of an input geometry.
enum RingTurnFlag : UInt8
{
    /// A ring of the result goes along a part of the ring: the ring itself is not in the result.
    RingHasTraversedTurn = 1,
    /// The ring has a turn that excludes it from the result as a whole.
    RingHasBlockedTurn = 2,
};

/// Makes the polygons of the result from the rings that the traversal made and from the rings of the inputs
/// that have no flags, and appends them to `output`.
///
/// `ring_flags1` and `ring_flags2` have an element (a combination of `RingTurnFlag`) for every ring of the geometry,
/// in the order of `ArealGeometry::ring`; a null pointer means no flags.
///
/// The rings of the traversal are passed inside `output`: their points are at the end of `output.points`,
/// from `staging_begin` on (after the points of the polygons that `output` already has),
/// and the ring `i` ends before the point `traversed_ring_ends[i]`.
template <typename CS>
void assembleRings(
    OverlayType type,
    const ArealGeometry & geometry1,
    const ArealGeometry & geometry2,
    const UInt8 * ring_flags1,
    const UInt8 * ring_flags2,
    std::span<const size_t> traversed_ring_ends,
    size_t staging_begin,
    Scratch & scratch,
    FlatMultiPolygon & output,
    CancellationBudget * cancellation);

}
