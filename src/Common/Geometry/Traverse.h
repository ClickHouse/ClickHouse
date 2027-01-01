#pragma once

#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/Types.h>

/** The last part of the overlay of two areal geometries (see `OverlayTypes.h`): the traversal and the assembly of the result.
  *
  * The method and the results are the ones of Boost.Geometry:
  * - the turns are the nodes of a graph (turns of one cluster are one node), an operation of a turn that follows
  *   the boundary of the result is an edge to the node that its boundary reaches next;
  * - a ring of the result is a closed walk in the graph that stays in one biconnected component of it:
  *   at every node the walk takes the edge that turns to the right most of all;
  * - the points of a ring are the turns and the vertices of the inputs between them;
  * - rings of the inputs that have no turns are taken as they are, if they are inside or outside the other geometry
  *   as the operation requires;
  * - every ring of a negative area becomes a hole of the smallest ring of a positive area that has it inside.
  *
  * The polygons, their rings and the points of the rings are written in the same order as Boost.Geometry writes them:
  * exterior rings clockwise, interior rings counterclockwise, all closed.
  *
  * There is one kind of input for which Boost.Geometry has no result to reproduce: where more than 16 boundaries
  * (23 with libc++) leave one point to the same side, and their comparison is not an ordering, its behaviour
  * is undefined (see `SortLikeStd.h`). It happens only with polygons that are not valid. The result is deterministic
  * for such inputs, and nothing else is promised about it.
  */

namespace DB
{
struct CancellationBudget;
}

namespace DB::Geo
{

/// What the inputs of the overlay are for Boost.Geometry, besides their rings.
///
/// Boost.Geometry numbers the polygons of a multi-polygon from 0, and gives no number (-1) to a geometry that is
/// a ring or a polygon by its type. The turns of the kernel always number the polygons from 0.
/// The difference shows in one place: when the traversal of a union has to choose between two boundaries that leave
/// a cluster of turns in the same direction and arrive to the same turn, it matches them with the boundaries
/// of that turn by the numbers of their polygons alone, whatever geometries they belong to. So the traversal
/// of the union of a polygon and a multi-polygon can take other boundaries than for two multi-polygons of the same rings.
struct OverlayInputKinds
{
    /// The first geometry is a ring or a polygon, not a multi-polygon (of any number of polygons).
    bool is_single1 = false;
    /// The same for the second geometry.
    bool is_single2 = false;
};

/// Walks the rings of the result from turn to turn, adds the rings of the inputs that take part in the result unchanged,
/// assigns holes to exterior rings and appends the polygons to `output`.
///
/// `turns` are enriched; `is_traversed` is set for the operations that the rings of the result went along
/// (and `component_id`, for the operations whose component had to be found).
/// The two operations of a turn can belong to the geometries in any order.
/// The turns and the clusters do not have to agree with each other, as they do not always agree in Boost.Geometry:
/// a turn can refer to a cluster that does not list it or does not exist (a discarded turn), and a cluster can list
/// a turn that refers to another cluster (where the tolerance of the comparisons is as large as the geometries,
/// a turn gets into the lists of two clusters). The lists of the clusters are in ascending order.
/// `reverse1` and `reverse2` tell that the segments of the turns refer to the rings of the geometry read backwards.
/// For the union and the intersection of geometries with clockwise exterior rings both are false,
/// for the difference `reverse2` is true.
template <typename CS>
void traverseAndAssemble(OverlayType type, const ArealGeometry & geometry1, const ArealGeometry & geometry2,
    bool reverse1, bool reverse2, Turns & turns, const TurnClusters & clusters, FlatMultiPolygon & output,
    OverlayInputKinds kinds, CancellationBudget * cancellation);

/// The overlay when one of the geometries, or both, have no points. Returns false if neither is empty: nothing is written then.
/// The result is not always a copy of the other geometry: its rings are assembled to polygons in the same way
/// as the rings of any result, so rings that are not valid (of less than 4 points, of no area, wrongly oriented)
/// are dropped or assigned to other polygons.
template <typename CS>
bool overlayWithEmptyInput(OverlayType type, const ArealGeometry & geometry1, const ArealGeometry & geometry2,
    bool reverse1, bool reverse2, FlatMultiPolygon & output, CancellationBudget * cancellation);

namespace Detail
{

/// What the traversal tells about its run: for tests.
struct TraverseDiagnostics
{
    /// How many times the boundaries of one point were ordered in a way that Boost.Geometry does not define.
    size_t undefined_orders = 0;
};

/// The first half of `traverseAndAssemble`: only walks the rings of the result from turn to turn.
/// The rings are appended to `rings` in the order of making, clockwise and closed. A ring of a negative area is a hole.
template <typename CS>
void traverseRings(OverlayType type, const ArealGeometry & geometry1, const ArealGeometry & geometry2,
    bool reverse1, bool reverse2, Turns & turns, const TurnClusters & clusters, FlatMultiLineString & rings,
    OverlayInputKinds kinds = {}, TraverseDiagnostics * diagnostics = nullptr);

}

}
