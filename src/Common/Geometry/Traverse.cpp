#include <Common/Geometry/Traverse.h>

#include <Common/Exception.h>
#include <Common/Geometry/Math.h>
#include <Common/Geometry/RingAssembly.h>
#include <Common/Geometry/Side.h>
#include <Common/Geometry/SortLikeStd.h>
#include <Common/Geometry/SphericalTraverseStrategies.h>
#include <Common/Geometry/TraverseScratch.h>
#include <Common/Geometry/TraverseStrategies.h>
#include <Interpreters/CancellationBudget.h>

#include <algorithm>
#include <limits>
#include <tuple>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace Geo
{

namespace
{

using Detail::Scratch;

/// The turns refer to each other and to the segments of the geometries by indices. They are made by the previous
/// stages of the overlay, so wrong indices mean a bug there, whatever the geometries are.
[[noreturn]] void throwInconsistentTurns(const char * what)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Inconsistent turns of the overlay of two geometries: {}", what);
}

/// The temporary arrays of the traversal have room for as many elements as the turns and the lists of the clusters
/// can give. One more element would mean that a count is wrong: it must be an exception, not a write out of the array.
void checkRoom(size_t size, size_t capacity)
{
    if (size >= capacity) [[unlikely]]
        throwInconsistentTurns("a temporary array of the traversal is too small");
}

/// An operation of a turn: `2 * turn_index + operation_index`.
/// The order of the codes is the order of the pairs (turn index, operation index).
using OperationCode = UInt32;

/// What the traversal needs to know about an operation at every step.
struct OperationInfo
{
    /// The node that the operation leads to, if it is `usable`.
    Int64 target_node;
    /// The biconnected component of the edge of the operation. All are 0 if the components do not matter.
    Int64 component;
    /// The boundary after the turn along this operation is a boundary of the result, and the next turn on it is known:
    /// the operation is an edge of the graph.
    bool usable;
    /// The next turn is among the turns of `target_node`. It is not so if the next turn refers to a cluster
    /// that does not list it: then the edge leads to the node, but a walk cannot take it.
    bool target_listed;
};

/// An edge that a ring can take from a node, with what is needed to compare it with the other edges of the node.
struct EdgeCandidate
{
    OperationCode code = 0;
    /// The side of `point` relative to the segment that the ring arrives to the node by.
    int side = 0;
    /// The first point of the boundary after the turn that is apart from the turn.
    Point point;
};

/// Sorts a few numbers and removes the duplicates. Returns the new size.
size_t sortUnique(Int64 * data, size_t size)
{
    if (size < 2)
        return size;
    if (size == 2)
    {
        if (data[0] == data[1])
            return 1;
        if (data[0] > data[1])
            std::swap(data[0], data[1]);
        return 2;
    }
    std::sort(data, data + size);
    return std::unique(data, data + size) - data;
}

/// The points are equal within a tolerance that is 100 times larger than the one of `PointEquals`:
/// used to find a point of a boundary that is far enough from a turn to tell the direction of the boundary.
bool approximatelyEquals(const Point & a, const Point & b)
{
    const Float64 factor = Math::toleranceFactor(a.x, b.x, a.y, b.y) * 100.0;
    return Math::equalsByFactor(a.x, b.x, factor) && Math::equalsByFactor(a.y, b.y, factor);
}


template <typename CS>
class Traverser
{
public:
    Traverser(
        OverlayType type,
        const ArealGeometry & geometry1_,
        const ArealGeometry & geometry2_,
        bool reverse1_,
        bool reverse2_,
        Turns & turns_,
        const TurnClusters & clusters_,
        OverlayInputKinds kinds_,
        Vector<Point> & points_,
        Scratch & scratch_,
        CancellationBudget * cancellation_,
        Detail::TraverseDiagnostics * diagnostics_ = nullptr)
        : is_union(type == OverlayType::Union)
        , allow_closed(type != OverlayType::Union)
        , kinds(kinds_)
        , geometry1(geometry1_)
        , geometry2(geometry2_)
        , reverse1(reverse1_)
        , reverse2(reverse2_)
        , turns(turns_)
        , clusters(clusters_)
        , turn_count(turns_.size())
        , points(points_)
        , scratch(scratch_)
        , cancellation(cancellation_)
        , diagnostics(diagnostics_)
    {
    }

    /// Appends the rings to `points`.
    void run()
    {
        prepare();
        if (components_matter)
            detectComponents();

        initial_size = points_size = points.size();
        data = points.data();
        iterate();
        points.resize(points_size);
    }

    /// For every operation (`2 * turn_index + operation_index`): a ring went along it.
    [[nodiscard]] const UInt8 * finishedOperations() const { return finished; }

    /// The ring `i` ends before the point `ringEnds()[i]` of `points`.
    [[nodiscard]] std::span<const size_t> ringEnds() const { return std::span<const size_t>(ring_ends, ring_count); }

private:
    /// The union follows the operations of the type `Union`, the intersection and the difference of the type `Intersection`.
    const bool is_union;
    /// A cluster whose turns leave no open space between the boundaries is not a node of the graph of the union.
    const bool allow_closed;
    const OverlayInputKinds kinds;

    const ArealGeometry & geometry1;
    const ArealGeometry & geometry2;
    const bool reverse1;
    const bool reverse2;
    Turns & turns;
    const TurnClusters & clusters;
    const size_t turn_count;
    Vector<Point> & points;
    Scratch & scratch;
    CancellationBudget * const cancellation;
    Detail::TraverseDiagnostics * diagnostics;

    /// For every operation.
    OperationInfo * operations = nullptr;
    /// The clusters that the turns refer to, in the ascending order of their identifiers. Usually they are the clusters
    /// of `clusters`. But a discarded turn can keep the identifier of a cluster that does not list it any more,
    /// or that does not exist any more: such a cluster is a null pointer here. It is a node without turns.
    const TurnCluster ** node_clusters = nullptr;
    size_t node_cluster_count = 0;
    /// For every turn: the position in `node_clusters` of the cluster it refers to, or -1. Null if no turn refers to a cluster.
    Int32 * cluster_of_turn = nullptr;
    /// The number of turns of the largest node.
    size_t max_node_turns = 1;
    /// The total size of the lists of the clusters. It can be more than the number of turns, see `clusters_overlap`.
    size_t listed_turn_count = 0;
    /// A cluster lists a turn that refers to another cluster or to none. Boost.Geometry makes such clusters where
    /// the tolerance of its comparisons is as large as the geometry (coordinates of about 1e15 with features of
    /// a few units): the equality of points is not transitive there, and a turn gets into the lists of two clusters
    /// while it refers to one of them. Then a turn is a turn of every node that lists it.
    bool clusters_overlap = false;
    /// Every node has at most one edge: a walk has no choice and no need to know the components.
    bool components_matter = false;
    /// If the components do not matter: for every turn, it is on a cycle of the graph. Only a walk that starts
    /// on a cycle returns to its start; the others are not started (with components, they would stop at once,
    /// where the component changes; without them they would go along a cycle that they have led to, in vain).
    UInt8 * is_on_cycle = nullptr;

    /// The operations that the rings that are finished went along.
    UInt8 * finished = nullptr;
    /// An operation was visited by the ring that is being made, if its stamp is `current_stamp`.
    UInt32 * visited_stamps = nullptr;
    UInt32 current_stamp = 0;
    OperationCode * visited = nullptr;
    size_t visited_count = 0;

    /// Not less than the absolute value of any coordinate of the points that were added to rings, for `SideFilter`.
    Float64 magnitude = 1;

    /// While the rings are made, `points` is a buffer that is larger than its content (so that the points are written
    /// to it directly): `points_size` is the size of the content, `data` is the buffer.
    Point * data = nullptr;
    size_t points_size = 0;
    size_t initial_size = 0;

    /// The ring that is being made starts here in `points`.
    size_t ring_begin = 0;
    size_t * ring_ends = nullptr;
    size_t ring_count = 0;

    /// Buffers for the targets and for the edges of one node.
    Int64 * start_targets = nullptr;
    Int64 * walk_targets = nullptr;
    OperationCode * node_operations = nullptr;
    EdgeCandidate * candidates = nullptr;

    /// The walks that were started from the nodes that are clusters: lists of (target node, component) per cluster.
    struct Start
    {
        Int64 target_node;
        Int64 component;
        Int32 next;
    };
    Start * cluster_starts = nullptr;
    size_t cluster_start_count = 0;
    Int32 * cluster_start_heads = nullptr;


    /// Nodes. A turn that does not refer to a cluster is a node, and all turns of a cluster are one node.
    /// The identifier of a node is the index of the turn, or `-(position of the cluster in node_clusters) - 1`.
    /// Nodes are ordered by their identifiers the same way as Boost.Geometry orders them (it identifies a cluster
    /// by `-cluster_id`): the clusters in the descending order, then the turns.
    /// The node of a turn is decided by the cluster that the turn refers to, and the turns of a node by the list
    /// of the cluster: the two do not always agree, see `node_clusters` and `clusters_overlap`.

    [[nodiscard]] Int64 nodeOf(size_t turn_index) const
    {
        if (cluster_of_turn && cluster_of_turn[turn_index] >= 0)
            return -static_cast<Int64>(cluster_of_turn[turn_index]) - 1;
        return static_cast<Int64>(turn_index);
    }

    [[nodiscard]] Int64 nodeOfChecked(Int64 turn_index) const
    {
        if (turn_index < 0 || static_cast<size_t>(turn_index) >= turn_count)
            throwInconsistentTurns("a turn refers to a turn that does not exist");
        return nodeOf(static_cast<size_t>(turn_index));
    }

    [[nodiscard]] const TurnCluster * clusterOf(Int64 node) const
    {
        /// A node is a cluster (its identifier is negative) only if some turn refers to a cluster, and then `node_clusters` is filled.
        chassert(node < 0 && node_clusters);
        return node_clusters[static_cast<size_t>(-node - 1)];
    }

    /// The node is a cluster that has no turns for the traversal: it has no list of turns, or it is closed
    /// (and closed clusters are not nodes of this operation).
    [[nodiscard]] bool isClusterWithoutTurns(Int64 node) const
    {
        if (node >= 0)
            return false;
        const TurnCluster * cluster = clusterOf(node);
        return !cluster || (!allow_closed && cluster->open_count == 0);
    }

    /// The turns of a node, in the ascending order.
    struct NodeTurns
    {
        const Int64 * data = nullptr;
        size_t size = 0;
        Int64 single = 0;

        [[nodiscard]] const Int64 * begin() const { return data ? data : &single; }
        [[nodiscard]] const Int64 * end() const { return begin() + size; }
    };

    [[nodiscard]] NodeTurns turnsOfNode(Int64 node) const
    {
        NodeTurns res;
        if (node >= 0)
        {
            res.single = node;
            res.size = 1;
        }
        else if (!isClusterWithoutTurns(node))
        {
            const TurnCluster * cluster = clusterOf(node);
            res.data = cluster->turn_indices.data();
            res.size = cluster->turn_indices.size();
        }
        return res;
    }

    [[nodiscard]] const TurnOperation & operation(OperationCode code) const { return turns[code >> 1].operations[code & 1]; }


    /// Which operations are edges.

    [[nodiscard]] bool isIncluded(const TurnOperation & op) const
    {
        return is_union ? op.enriched.count_left == 0 : op.enriched.count_right >= 2;
    }

    /// Of two operations that continue along the same line (the boundaries are collinear after the turn),
    /// for the union: the one that does not have a polygon on the left, then the one that leaves the common line
    /// to the left, and of two that leave it to the same side, the one that does it first if they go to the left
    /// and last if they go to the right.
    static bool isBetterCollinearForUnion(const TurnOperation & op, const TurnOperation & other_op)
    {
        if (op.enriched.count_left > 0 && other_op.enriched.count_left == 0)
            return false;
        if (op.enriched.count_left == 0 && other_op.enriched.count_left > 0)
            return true;

        if (op.enriched.ahead_side != other_op.enriched.ahead_side)
            return op.enriched.ahead_side > other_op.enriched.ahead_side;

        return op.enriched.ahead_side == 1
            ? op.enriched.ahead_distance_of_side_change <= other_op.enriched.ahead_distance_of_side_change
            : op.enriched.ahead_distance_of_side_change >= other_op.enriched.ahead_distance_of_side_change;
    }

    /// For two operations that continue along the same line: the next turn of one of them is the turn
    /// after the next turn of the other one. `decided` is false if it is so for none or for both.
    struct TargetAhead
    {
        bool decided = false;
        bool is_ahead = false;
    };

    [[nodiscard]] TargetAhead isTargetAhead(size_t turn_index, int operation_index) const
    {
        const Turn & turn = turns[turn_index];
        const Int64 target = turn.operations[operation_index].enriched.travels_to_ip_index;
        const Int64 other_target = turn.operations[1 - operation_index].enriched.travels_to_ip_index;

        if (target < 0 || other_target < 0 || target == other_target)
            return {};
        if (static_cast<size_t>(target) >= turn_count || static_cast<size_t>(other_target) >= turn_count)
            throwInconsistentTurns("a turn refers to a turn that does not exist");

        if (turn.isClustered() && (turns[target].cluster_id == turn.cluster_id || turns[other_target].cluster_id == turn.cluster_id))
            return {};

        auto has_target = [](const Turn & from, Int64 to)
        {
            return from.operations[0].enriched.travels_to_ip_index == to || from.operations[1].enriched.travels_to_ip_index == to;
        };

        const bool is_ahead = has_target(turns[target], other_target);
        const bool is_other_ahead = has_target(turns[other_target], target);
        if (is_ahead == is_other_ahead)
            return {};

        return {true, is_ahead};
    }

    [[nodiscard]] bool isBetterCollinearForIntersection(size_t turn_index, int operation_index) const
    {
        const TurnOperation & op = turns[turn_index].operations[operation_index];
        const TurnOperation & other_op = turns[turn_index].operations[1 - operation_index];

        if (op.enriched.count_right < 2 && other_op.enriched.count_right >= 2)
            return false;
        if (op.enriched.count_right >= 0 && other_op.enriched.count_right < 2)
            return true;

        const TargetAhead ahead = isTargetAhead(turn_index, operation_index);
        if (ahead.decided)
            return ahead.is_ahead;

        return op.enriched.ahead_distance_of_side_change <= other_op.enriched.ahead_distance_of_side_change;
    }

    [[nodiscard]] bool isTargetOperation(size_t turn_index, int operation_index) const
    {
        const TurnOperation & op = turns[turn_index].operations[operation_index];
        if (op.enriched.travels_to_ip_index < 0 || op.enriched.travels_to_ip_index >= static_cast<Int64>(turn_count))
            return false;

        if (op.operation == (is_union ? TurnOperationType::Union : TurnOperationType::Intersection))
            return true;
        if (op.operation != TurnOperationType::Continue)
            return false;

        return is_union
            ? isBetterCollinearForUnion(op, turns[turn_index].operations[1 - operation_index])
            : isBetterCollinearForIntersection(turn_index, operation_index);
    }


    /// Checks the clusters and finds the cluster of every turn.
    void prepareClusters()
    {
        for (size_t position = 0; position < clusters.size(); ++position)
        {
            const TurnCluster & cluster = clusters[position];
            if (cluster.id <= 0 || (position > 0 && clusters[position - 1].id >= cluster.id))
                throwInconsistentTurns("the clusters are not ordered");

            Int64 previous = -1;
            for (Int64 index : cluster.turn_indices)
            {
                if (index <= previous || static_cast<size_t>(index) >= turn_count)
                    throwInconsistentTurns("the turns of a cluster are not ordered or do not exist");
                previous = index;
                clusters_overlap |= turns[index].cluster_id != cluster.id;
            }
            max_node_turns = std::max(max_node_turns, cluster.turn_indices.size());
            listed_turn_count += cluster.turn_indices.size();
        }

        size_t clustered_turn_count = 0;
        for (size_t i = 0; i < turn_count; ++i)
            clustered_turn_count += turns[i].cluster_id > 0;

        if (clustered_turn_count == 0 && clusters.empty())
            return;

        auto find_cluster = [&](Int64 id) -> Int32
        {
            auto it = std::lower_bound(clusters.begin(), clusters.end(), id, [](const TurnCluster & cluster, Int64 value) { return cluster.id < value; });
            return it != clusters.end() && it->id == id ? static_cast<Int32>(it - clusters.begin()) : -1;
        };

        cluster_of_turn = scratch.allocateFilled<Int32>(turn_count, -1);
        Int64 * missing_ids = scratch.allocate<Int64>(clustered_turn_count);
        size_t missing_count = 0;
        for (size_t i = 0; i < turn_count; ++i)
        {
            const Int64 id = turns[i].cluster_id;
            if (id <= 0)
                continue;
            cluster_of_turn[i] = find_cluster(id);
            if (cluster_of_turn[i] < 0)
            {
                missing_ids[missing_count] = id;
                ++missing_count;
            }
        }

        if (missing_count == 0)
        {
            node_cluster_count = clusters.size();
            node_clusters = scratch.allocate<const TurnCluster *>(node_cluster_count);
            for (size_t position = 0; position < node_cluster_count; ++position)
                node_clusters[position] = &clusters[position];
            return;
        }

        /// Some turns refer to clusters that do not exist: they are nodes too, in the order of the identifiers.
        missing_count = sortUnique(missing_ids, missing_count);
        node_cluster_count = clusters.size() + missing_count;
        node_clusters = scratch.allocate<const TurnCluster *>(node_cluster_count);
        Int64 * node_cluster_ids = scratch.allocate<Int64>(node_cluster_count);

        size_t next_cluster = 0;
        size_t next_missing = 0;
        for (size_t position = 0; position < node_cluster_count; ++position)
        {
            if (next_missing == missing_count || (next_cluster < clusters.size() && clusters[next_cluster].id < missing_ids[next_missing]))
            {
                node_clusters[position] = &clusters[next_cluster];
                node_cluster_ids[position] = clusters[next_cluster].id;
                ++next_cluster;
            }
            else
            {
                node_clusters[position] = nullptr;
                node_cluster_ids[position] = missing_ids[next_missing];
                ++next_missing;
            }
        }

        for (size_t i = 0; i < turn_count; ++i)
        {
            const Int64 id = turns[i].cluster_id;
            if (id > 0)
                cluster_of_turn[i] = static_cast<Int32>(std::lower_bound(node_cluster_ids, node_cluster_ids + node_cluster_count, id) - node_cluster_ids);
        }
    }

    void prepare()
    {
        if (turn_count > static_cast<size_t>(std::numeric_limits<Int32>::max()) / 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many intersections of two geometries: {}", turn_count);

        prepareClusters();

        /// Without clusters, if no turn has two edges, a walk has no choice.
        operations = scratch.allocate<OperationInfo>(2 * turn_count);
        components_matter = !clusters.empty();
        for (size_t i = 0; i < turn_count; ++i)
        {
            const Turn & turn = turns[i];
            int usable_count = 0;
            for (int j = 0; j < 2; ++j)
            {
                const TurnOperation & op = turn.operations[j];
                OperationInfo & info = operations[2 * i + j];
                info.usable = isIncluded(op) && isTargetOperation(i, j);
                info.target_node = 0;
                info.target_listed = true;
                info.component = 0;
                if (info.usable)
                {
                    const Int64 target_turn = op.enriched.travels_to_ip_index;
                    info.target_node = nodeOf(static_cast<size_t>(target_turn));
                    if (info.target_node < 0)
                    {
                        const TurnCluster * cluster = clusterOf(info.target_node);
                        info.target_listed = cluster && std::binary_search(cluster->turn_indices.begin(), cluster->turn_indices.end(), target_turn);
                    }
                    ++usable_count;
                }
            }

            /// The operations of a discarded turn are never taken.
            if (usable_count == 2 && !turn.discarded)
                components_matter = true;
        }

        if (components_matter)
        {
            for (size_t code = 0; code < 2 * turn_count; ++code)
                operations[code].component = operation(static_cast<OperationCode>(code)).enriched.component_id;
        }
        else
            findCycles();

        finished = scratch.allocateFilled<UInt8>(2 * turn_count, 0);
        visited_stamps = scratch.allocateFilled<UInt32>(2 * turn_count, 0);
        visited = scratch.allocate<OperationCode>(2 * turn_count);

        /// Every ring finishes at least one operation.
        ring_ends = scratch.allocate<size_t>(2 * turn_count);

        const size_t max_node_operations = 2 * max_node_turns;
        start_targets = scratch.allocate<Int64>(max_node_operations);
        walk_targets = scratch.allocate<Int64>(max_node_operations);
        node_operations = scratch.allocate<OperationCode>(max_node_operations);
        candidates = scratch.allocate<EdgeCandidate>(max_node_operations);

        if (node_cluster_count != 0)
        {
            /// A start is made by at least one operation of a turn of the cluster.
            cluster_starts = scratch.allocate<Start>(2 * listed_turn_count);
            cluster_start_heads = scratch.allocateFilled<Int32>(node_cluster_count, -1);
        }
    }


    /// Marks the turns that are on cycles of the graph, when every node is a turn with at most one edge.
    void findCycles()
    {
        enum State : UInt8
        {
            NotVisited = 0,
            OnCycle = 1,
            OnPath = 2,
            NotOnCycle = 3,
        };

        /// The next turn of a walk, or -1 if the walk cannot go on from the turn.
        auto next_of = [&](size_t turn_index) -> Int64
        {
            if (turns[turn_index].discarded)
                return -1;
            for (int j = 0; j < 2; ++j)
                if (operations[2 * turn_index + j].usable)
                    return operations[2 * turn_index + j].target_node;
            return -1;
        };

        is_on_cycle = scratch.allocateFilled<UInt8>(turn_count, NotVisited);
        UInt32 * path = scratch.allocate<UInt32>(turn_count);

        for (size_t start = 0; start < turn_count; ++start)
        {
            if (is_on_cycle[start] != NotVisited)
                continue;

            /// Follow the edges until the walk stops or comes to a turn that was visited: if that turn is on this path,
            /// the path from it on is a cycle.
            size_t path_size = 0;
            size_t cycle_begin = 0;
            bool has_cycle = false;
            Int64 current = static_cast<Int64>(start);
            while (current >= 0)
            {
                if (is_on_cycle[current] == OnPath)
                {
                    while (path[cycle_begin] != current)
                        ++cycle_begin;
                    has_cycle = true;
                    break;
                }
                if (is_on_cycle[current] != NotVisited)
                    break;

                is_on_cycle[current] = OnPath;
                path[path_size] = static_cast<UInt32>(current);
                ++path_size;
                current = next_of(static_cast<size_t>(current));
            }

            for (size_t i = 0; i < path_size; ++i)
                is_on_cycle[path[i]] = has_cycle && i >= cycle_begin ? OnCycle : NotOnCycle;
        }

        /// (A node that is a cluster without turns ends a walk: its identifier is negative.)
        for (size_t i = 0; i < turn_count; ++i)
            is_on_cycle[i] = is_on_cycle[i] == OnCycle;
    }

    /// The biconnected components of the graph.
    ///
    /// A ring of the result must stay in one component: where two parts of the result touch in one point
    /// (a node that is an articulation point), a walk that could go on to the other part would make one ring
    /// that touches itself instead of two rings.
    ///
    /// The components are found by the depth-first search of Hopcroft and Tarjan. Their numbers do not matter by themselves,
    /// only which operations have the same number. Still, the graph is built and searched in the same order
    /// as Boost.Geometry does it (with Boost.Graph), which gives the same numbers: it makes the comparison
    /// of the two implementations direct. Some operations do not get a component: if several operations go
    /// from one node to another one along different segments, only the last of them gets it (and the others keep
    /// the component they had, normally -1). It is so in Boost.Geometry and the results depend on it.
    void detectComponents()
    {
        struct Edge
        {
            Int64 source_node = 0;
            Int64 target_node = 0;
            SegmentId seg_id;

            [[nodiscard]] auto key() const { return std::tie(source_node, target_node, seg_id); }
        };

        /// 1. The edges, in the order of (source, target, segment), without duplicates.
        /// A turn gives its edges to every cluster that lists it, and to itself if it refers to no cluster:
        /// two edges for every entry of the lists of the clusters and two for every turn at most.
        const size_t edge_capacity = 2 * (listed_turn_count + turn_count);
        Edge * edges = scratch.allocate<Edge>(edge_capacity);
        size_t edge_count = 0;

        auto add_edges_of_turn = [&](size_t turn_index, Int64 node)
        {
            for (int j = 0; j < 2; ++j)
            {
                const OperationInfo & info = operations[2 * turn_index + j];
                if (info.usable)
                {
                    checkRoom(edge_count, edge_capacity);
                    edges[edge_count] = Edge{node, info.target_node, turns[turn_index].operations[j].seg_id};
                    ++edge_count;
                }
            }
        };

        for (size_t position = 0; position < node_cluster_count; ++position)
            if (node_clusters[position])
                for (Int64 index : node_clusters[position]->turn_indices)
                    add_edges_of_turn(static_cast<size_t>(index), -static_cast<Int64>(position) - 1);

        for (size_t i = 0; i < turn_count; ++i)
            if (!turns[i].discarded && nodeOf(i) >= 0)
                add_edges_of_turn(i, static_cast<Int64>(i));

        if (edge_count == 0)
            return;

        std::sort(edges, edges + edge_count, [](const Edge & left, const Edge & right) { return left.key() < right.key(); });
        edge_count = std::unique(edges, edges + edge_count, [](const Edge & left, const Edge & right) { return left.key() == right.key(); }) - edges;

        /// 2. The vertices are numbered in the order of their first appearance in the edges.
        /// Several edges between the same two nodes are one arc; it remembers the segment of the last edge.
        /// An edge from a node to itself is a path through an extra vertex, so that it is a cycle of two arcs.
        struct Arc
        {
            UInt32 source = 0;
            UInt32 target = 0;
            SegmentId seg_id;
        };

        constexpr UInt32 no_vertex = std::numeric_limits<UInt32>::max();
        UInt32 * vertex_of_turn = scratch.allocateFilled<UInt32>(turn_count, no_vertex);
        UInt32 * vertex_of_cluster = scratch.allocateFilled<UInt32>(node_cluster_count, no_vertex);
        Int64 * node_of_vertex = scratch.allocate<Int64>(2 * edge_count);
        Arc * arcs = scratch.allocate<Arc>(2 * edge_count);
        UInt32 vertex_count = 0;
        size_t arc_count = 0;

        auto vertex_of = [&](Int64 node) -> UInt32
        {
            UInt32 & vertex = node >= 0 ? vertex_of_turn[node] : vertex_of_cluster[-node - 1];
            if (vertex == no_vertex)
            {
                vertex = vertex_count;
                ++vertex_count;
                node_of_vertex[vertex] = node;
            }
            return vertex;
        };

        for (size_t i = 0; i < edge_count; ++i)
        {
            const Edge & edge = edges[i];
            const UInt32 source = vertex_of(edge.source_node);
            const UInt32 target = vertex_of(edge.target_node);

            if (source != target)
            {
                if (i > 0 && edges[i - 1].source_node == edge.source_node && edges[i - 1].target_node == edge.target_node)
                    arcs[arc_count - 1].seg_id = edge.seg_id;
                else
                {
                    arcs[arc_count] = Arc{source, target, edge.seg_id};
                    ++arc_count;
                }
            }
            else
            {
                const UInt32 extra = vertex_count;
                ++vertex_count;
                node_of_vertex[extra] = edge.source_node;
                arcs[arc_count] = Arc{source, extra, edge.seg_id};
                ++arc_count;
                arcs[arc_count] = Arc{extra, source, edge.seg_id};
                ++arc_count;
            }
        }

        /// 3. The arcs in the order of (source, target) are the edges of an undirected graph, in the order of adding.
        /// Two opposite arcs are two parallel edges of it.
        std::sort(arcs, arcs + arc_count, [](const Arc & left, const Arc & right)
        {
            return std::tie(left.source, left.target) < std::tie(right.source, right.target);
        });

        /// The edges of every vertex, in the order of adding.
        struct Incidence
        {
            UInt32 neighbor;
            UInt32 arc;
        };

        UInt32 * offsets = scratch.allocateFilled<UInt32>(vertex_count + 1, 0);
        for (size_t i = 0; i < arc_count; ++i)
        {
            ++offsets[arcs[i].source + 1];
            ++offsets[arcs[i].target + 1];
        }
        for (UInt32 vertex = 0; vertex < vertex_count; ++vertex)
            offsets[vertex + 1] += offsets[vertex];

        Incidence * incidences = scratch.allocate<Incidence>(2 * arc_count);
        {
            UInt32 * fill = scratch.allocate<UInt32>(vertex_count);
            std::copy(offsets, offsets + vertex_count, fill);
            for (size_t i = 0; i < arc_count; ++i)
            {
                incidences[fill[arcs[i].source]] = Incidence{arcs[i].target, static_cast<UInt32>(i)};
                ++fill[arcs[i].source];
                incidences[fill[arcs[i].target]] = Incidence{arcs[i].source, static_cast<UInt32>(i)};
                ++fill[arcs[i].target];
            }
        }

        /// 4. The depth-first search. An edge is put on a stack when the search goes along it for the first time;
        /// when the search leaves a vertex from which no vertex above its parent can be reached,
        /// the edges that are on the stack above the edge from the parent, and this edge, are a component.
        /// A second edge to the parent is not put on the stack, so it gets no component here.
        enum Color : UInt8
        {
            White,
            Gray,
            Black,
        };

        struct Frame
        {
            UInt32 vertex;
            UInt32 position;
        };

        struct StackedEdge
        {
            UInt32 arc;
            UInt32 source;
        };

        UInt8 * colors = scratch.allocateFilled<UInt8>(vertex_count, White);
        UInt32 * predecessors = scratch.allocate<UInt32>(vertex_count);
        UInt32 * discover_times = scratch.allocate<UInt32>(vertex_count);
        UInt32 * low_points = scratch.allocate<UInt32>(vertex_count);
        UInt32 * arc_components = scratch.allocateFilled<UInt32>(arc_count, 0);
        Frame * frames = scratch.allocate<Frame>(vertex_count);
        StackedEdge * edge_stack = scratch.allocate<StackedEdge>(arc_count);
        size_t edge_stack_size = 0;
        UInt32 time = 0;
        UInt32 component_count = 0;

        for (UInt32 vertex = 0; vertex < vertex_count; ++vertex)
            predecessors[vertex] = vertex;

        for (UInt32 root = 0; root < vertex_count; ++root)
        {
            if (colors[root] != White)
                continue;

            colors[root] = Gray;
            ++time;
            discover_times[root] = low_points[root] = time;
            frames[0] = Frame{root, offsets[root]};
            size_t depth = 1;

            while (depth > 0)
            {
                Frame & frame = frames[depth - 1];
                const UInt32 vertex = frame.vertex;
                bool descended = false;

                while (frame.position < offsets[vertex + 1])
                {
                    const Incidence incidence = incidences[frame.position];
                    ++frame.position;
                    const UInt32 neighbor = incidence.neighbor;
                    if (colors[neighbor] == White)
                    {
                        checkRoom(edge_stack_size, arc_count);
                        edge_stack[edge_stack_size] = StackedEdge{incidence.arc, vertex};
                        ++edge_stack_size;
                        predecessors[neighbor] = vertex;
                        colors[neighbor] = Gray;
                        ++time;
                        discover_times[neighbor] = low_points[neighbor] = time;
                        frames[depth] = Frame{neighbor, offsets[neighbor]};
                        ++depth;
                        descended = true;
                        break;
                    }
                    if (colors[neighbor] == Gray && neighbor != predecessors[vertex])
                    {
                        checkRoom(edge_stack_size, arc_count);
                        edge_stack[edge_stack_size] = StackedEdge{incidence.arc, vertex};
                        ++edge_stack_size;
                        low_points[vertex] = std::min(low_points[vertex], discover_times[neighbor]);
                    }
                }

                if (descended)
                    continue;

                colors[vertex] = Black;
                --depth;

                const UInt32 parent = predecessors[vertex];
                if (parent == vertex)
                    continue;

                low_points[parent] = std::min(low_points[parent], low_points[vertex]);
                if (low_points[vertex] >= discover_times[parent])
                {
                    /// The edge from the parent is on the stack, under the edges of the component.
                    while (edge_stack_size > 1 && discover_times[edge_stack[edge_stack_size - 1].source] >= discover_times[vertex])
                    {
                        --edge_stack_size;
                        arc_components[edge_stack[edge_stack_size].arc] = component_count;
                    }
                    if (edge_stack_size == 0)
                        throwInconsistentTurns("the search of the components of the graph has lost an edge");
                    --edge_stack_size;
                    arc_components[edge_stack[edge_stack_size].arc] = component_count;
                    ++component_count;
                }
            }
        }

        /// 5. Of two parallel edges, the second one takes the component of the first one.
        for (size_t i = 0; i < arc_count; ++i)
        {
            const Arc & arc = arcs[i];
            if (arc.target >= arc.source)
                continue;

            const Arc * opposite = std::lower_bound(arcs, arcs + i, arc, [](const Arc & left, const Arc & right)
            {
                return std::tie(left.source, left.target) < std::tie(right.target, right.source);
            });
            if (opposite != arcs + i && opposite->source == arc.target && opposite->target == arc.source)
                arc_components[i] = arc_components[opposite - arcs];
        }

        /// 6. The operations that go along an arc, by the segment that the arc remembers, get its component.
        for (size_t i = 0; i < arc_count; ++i)
        {
            const Arc & arc = arcs[i];
            const Int64 source_node = node_of_vertex[arc.source];
            const Int64 target_node = node_of_vertex[arc.target];
            const Int64 component = arc_components[i];

            const NodeTurns source_turns = turnsOfNode(source_node);
            charge(cancellation, source_turns.size);
            for (Int64 turn_index : source_turns)
            {
                Turn & turn = turns[turn_index];
                for (int j = 0; j < 2; ++j)
                {
                    TurnOperation & op = turn.operations[j];
                    if (op.enriched.travels_to_ip_index < 0)
                        continue;
                    if (nodeOfChecked(op.enriched.travels_to_ip_index) != target_node || op.seg_id != arc.seg_id)
                        continue;

                    op.enriched.component_id = component;
                    operations[2 * turn_index + j].component = component;
                    if (turn.both(TurnOperationType::Continue))
                    {
                        /// Both operations go along the same line.
                        turn.operations[1 - j].enriched.component_id = component;
                        operations[2 * turn_index + (1 - j)].component = component;
                    }
                }
            }
        }
    }


    /// The nodes that the edges of one component lead to from the turns of a node, in the ascending order.
    size_t targetNodes(const NodeTurns & node_turns, Int64 component, Int64 * targets) const
    {
        charge(cancellation, node_turns.size);
        size_t count = 0;
        for (Int64 turn_index : node_turns)
        {
            if (turns[turn_index].discarded)
                continue;
            for (int j = 0; j < 2; ++j)
            {
                const OperationInfo & info = operations[2 * turn_index + j];
                if (info.usable && info.component == component)
                {
                    targets[count] = info.target_node;
                    ++count;
                }
            }
        }
        return sortUnique(targets, count);
    }

    /// The turn is one of the turns of one of the nodes: it is the node, or the cluster of the node lists it.
    [[nodiscard]] bool isTurnOfAnyNode(Int64 turn_index, const Int64 * nodes, size_t node_count) const
    {
        for (size_t i = 0; i < node_count; ++i)
        {
            const Int64 node = nodes[i];
            if (node >= 0)
            {
                if (node == turn_index)
                    return true;
            }
            else if (!isClusterWithoutTurns(node))
            {
                const TurnCluster * cluster = clusterOf(node);
                if (std::binary_search(cluster->turn_indices.begin(), cluster->turn_indices.end(), turn_index))
                    return true;
            }
        }
        return false;
    }

    /// The edges from a node to some of the nodes, in the ascending order. Edges of every component are taken.
    /// An edge leads to a node if its next turn is one of the turns of the node.
    size_t operationsTo(Int64 source_node, const Int64 * targets, size_t target_count, OperationCode * codes) const
    {
        size_t count = 0;
        for (Int64 turn_index : turnsOfNode(source_node))
        {
            for (int j = 0; j < 2; ++j)
            {
                const OperationInfo & info = operations[2 * turn_index + j];
                if (!info.usable)
                    continue;

                charge(cancellation, target_count);
                if (clusters_overlap)
                {
                    /// The next turn can be a turn of a node that it does not refer to.
                    if (!isTurnOfAnyNode(turns[turn_index].operations[j].enriched.travels_to_ip_index, targets, target_count))
                        continue;
                }
                else
                {
                    /// Only the node that the next turn refers to can have it.
                    if (std::find(targets, targets + target_count, info.target_node) == targets + target_count)
                        continue;
                    if (!info.target_listed || isClusterWithoutTurns(info.target_node))
                        continue;
                }
                codes[count] = static_cast<OperationCode>(2 * turn_index + j);
                ++count;
            }
        }
        return count;
    }


    /// The ring that is being made: the points of `points` from `ring_begin` on.

    [[nodiscard]] bool isCollinear(const Point & segment_a, const Point & segment_b, const Point & point) const
    {
        /// Most points of a ring are not on one line with the two points before them, and it is proven cheaply.
        if (SideFilter<CS>::certainSide(segment_a, segment_b, point, magnitude) != 0)
            return false;
        return Side<CS>::apply(segment_a, segment_b, point) == 0;
    }

    /// The path `segment_a`, `segment_b`, `point` turns back along itself, or `point` repeats `segment_b`.
    [[nodiscard]] bool isSpikeOrEqual(const Point & segment_a, const Point & segment_b, const Point & point) const
    {
        return isCollinear(segment_a, segment_b, point) && DirectionCode<CS>::apply(segment_a, segment_b, point) < 1;
    }

    /// Makes room for `count` more points. The buffer grows by as much as the rings have taken so far,
    /// so that it is not filled with zeros more than twice the size of the rings.
    void reserveMore(size_t count)
    {
        if (points_size + count > points.size())
        {
            points.resize(points_size + count + std::max<size_t>(16, points_size - initial_size));
            data = points.data();
        }
    }

    /// Adds a point to the ring. The points before it that are on one line with it and with their previous point
    /// are removed: the ring has no vertex in the middle of a straight part, and no spikes.
    void appendNoCollinear(const Point & point)
    {
        if (points_size - ring_begin == 1 && PointEquals<CS>::apply(data[ring_begin], point))
            return;

        magnitude = SideFilter<CS>::magnitudeOf(PointsView(&point, 1), magnitude);
        reserveMore(1);
        data[points_size] = point;
        ++points_size;
        while (points_size - ring_begin >= 3 && isCollinear(data[points_size - 3], data[points_size - 2], point))
        {
            /// Without the point before the last one.
            data[points_size - 2] = point;
            --points_size;
        }
    }

    /// Adds the vertices of an input ring to the ring. Only the points before which the path would turn back
    /// (spikes) and repeated points are removed: the vertices of the inputs on straight parts stay.
    void appendNoSpikes(const Point * source, size_t count)
    {
        magnitude = SideFilter<CS>::magnitudeOf(PointsView(source, count), magnitude);
        reserveMore(count);

        Point * const ring = data + ring_begin;
        Point * end = data + points_size;
        for (size_t i = 0; i < count; ++i)
        {
            const Point & point = source[i];
            if (end - ring == 1 && PointEquals<CS>::apply(ring[0], point))
                continue;

            *end = point;
            ++end;
            while (end - ring >= 3 && isSpikeOrEqual(end[-3], end[-2], point))
            {
                /// Without the point before the last one.
                end[-2] = point;
                --end;
            }
        }
        points_size = end - data;
    }

    /// If the ring goes through its first point along a straight line, the point is not a vertex: the ring starts
    /// from its next point instead. Repeated until the first point is a vertex.
    void removeSpikesAtClosure()
    {
        size_t begin = ring_begin;
        while (points_size - begin >= 4)
        {
            if (!isCollinear(data[points_size - 2], data[begin], data[begin + 1]))
                break;

            /// Without the first and the last point (which are the same point), and closed again.
            ++begin;
            data[points_size - 1] = data[begin];
        }

        if (begin != ring_begin)
        {
            std::copy(data + begin, data + points_size, data + ring_begin);
            points_size -= begin - ring_begin;
        }
    }

    /// The ring of a segment, in the order that the indices of the turns refer to. Empty if there is no such ring.
    [[nodiscard]] PointsView ringOf(const SegmentId & seg_id) const
    {
        const ArealGeometry & geometry = seg_id.source_index == 0 ? geometry1 : geometry2;
        if (seg_id.source_index == 0 ? reverse1 : reverse2)
            return geometry.ringPoints(seg_id.multi_index, seg_id.ring_index, true);

        const Int64 position = geometry.ringPosition(seg_id.multi_index, seg_id.ring_index);
        return position < 0 ? PointsView() : geometry.ring(static_cast<size_t>(position)).points;
    }

    /// Adds the vertices of an input ring from the end of a segment to the vertex `to_index`, around the ring if needed.
    void copySegments(const SegmentId & seg_id, Int64 to_index)
    {
        PointsView ring = ringOf(seg_id);
        const Int64 size = static_cast<Int64>(ring.size());
        const Int64 from_index = static_cast<Int64>(seg_id.segment_index) + 1;
        if (from_index < 0 || from_index >= size || to_index < 0 || to_index >= size)
            throwInconsistentTurns("a turn refers to a segment that does not exist");

        charge(cancellation, static_cast<size_t>(from_index <= to_index ? to_index - from_index + 1 : size - from_index + to_index + 1));
        if (from_index <= to_index)
        {
            appendNoSpikes(ring.data() + from_index, static_cast<size_t>(to_index - from_index + 1));
        }
        else
        {
            /// The last point of a ring repeats the first one: it is passed twice and added once.
            appendNoSpikes(ring.data() + from_index, static_cast<size_t>(size - from_index));
            appendNoSpikes(ring.data(), static_cast<size_t>(to_index + 1));
        }
    }

    /// Adds the vertices between the turn of an operation and the next turn of its boundary.
    void useVertices(OperationCode code, bool is_round_trip)
    {
        const TurnOperation & op = operation(code);
        const Int64 to_vertex_index = op.enriched.travels_to_vertex_index;
        if (to_vertex_index < 0)
            return;

        if (op.seg_id.segment_index == to_vertex_index && !is_round_trip)
        {
            /// The last vertex before the next turn is the start of the segment of this turn: either the next turn
            /// is before this one on the same segment and the boundary goes around the whole ring,
            /// or it is after this one and there are no vertices in between.
            const Turn & next_turn = turns[op.enriched.travels_to_ip_index];
            bool goes_around = false;
            for (const TurnOperation & next_op : next_turn.operations)
            {
                if (next_op.seg_id == op.seg_id && next_op.fraction < op.fraction)
                    goes_around = true;
            }
            if (!goes_around)
                return;
        }

        copySegments(op.seg_id, to_vertex_index);
    }


    /// The choice of the edge at a node with several edges.

    /// The first point of the boundary after the turn of an operation that is apart from the turn:
    /// one of the next 9 vertices (the last of them, if all are near).
    [[nodiscard]] Point pointAfterTurn(const TurnOperation & op, const Point & turn_point) const
    {
        Point point;
        if (op.seg_id.source_index != 0 && op.seg_id.source_index != 1)
            return point;

        PointsView ring = ringOf(op.seg_id);
        if (ring.size() < 2)
            throwInconsistentTurns("a turn refers to a segment that does not exist");

        const Int64 segment_count = static_cast<Int64>(ring.size()) - 1;
        Int64 offset = 1;
        do
        {
            Int64 index = (static_cast<Int64>(op.seg_id.segment_index) + offset) % segment_count;
            if (index < 0)
                index += segment_count;
            point = ring[index];
            ++offset;
        } while (approximatelyEquals(point, turn_point) && offset < 10);
        return point;
    }

    /// For two edges of a cluster of the union that go to the same turn and cannot be told apart at the cluster:
    /// the one that arrives to the turn as a boundary of the union. Returns false if it is not clear either.
    bool selectByIncoming(OperationCode code0, OperationCode code1, OperationCode & result) const
    {
        const TurnOperation & op0 = operation(code0);
        const TurnOperation & op1 = operation(code1);
        if (op0.enriched.travels_to_ip_index != op1.enriched.travels_to_ip_index || op0.enriched.travels_to_ip_index < 0)
            return false;

        const Turn & target_turn = turns[op0.enriched.travels_to_ip_index];
        const TurnOperation & target_op0 = target_turn.operations[0];
        const TurnOperation & target_op1 = target_turn.operations[1];

        const bool is_for_union0 = target_op0.enriched.count_left_incoming == 0;
        const bool is_for_union1 = target_op1.enriched.count_left_incoming == 0;
        if (is_for_union0 == is_for_union1)
            return false;

        /// The boundaries are matched by the number of the polygon alone, as Boost.Geometry numbers them:
        /// a geometry that is not a multi-polygon has the number -1.
        auto polygon_number = [&](const TurnOperation & op) -> Int32
        {
            const bool is_single = op.seg_id.source_index == 0 ? kinds.is_single1 : kinds.is_single2;
            return is_single ? -1 : op.seg_id.multi_index;
        };

        if (polygon_number(target_op0) == polygon_number(target_op1))
            return false;

        const TurnOperation & target_op = is_for_union0 ? target_op0 : target_op1;
        if (polygon_number(target_op) == polygon_number(op0))
        {
            result = code0;
            return true;
        }
        if (polygon_number(target_op) == polygon_number(op1))
        {
            result = code1;
            return true;
        }
        return false;
    }

    /// The comparison of two edges that continue the arriving segment straight on. It is not an order:
    /// it is true for most pairs both ways.
    [[nodiscard]] bool isCollinearEdgeBefore(const EdgeCandidate & a, const EdgeCandidate & b) const
    {
        const Int64 target_b = operations[b.code].target_node;

        const TurnOperation & other_op_a = operation(a.code ^ 1);
        const TurnOperation & other_op_b = operation(b.code ^ 1);

        if (other_op_a.enriched.travels_to_ip_index == -1)
            return true;
        if (other_op_b.enriched.travels_to_ip_index == -1)
            return false;

        const Int64 other_target_a = nodeOfChecked(other_op_a.enriched.travels_to_ip_index);
        const Int64 other_target_b = nodeOfChecked(other_op_b.enriched.travels_to_ip_index);

        /// The second edge goes through one of the targets of the first one.
        if (target_b == other_target_a || target_b == other_target_b)
            return false;

        return true;
    }

    /// The edge that turns to the right most of all, relative to the segment from `p1` (the last point of the ring)
    /// to `p2` (the point of the node).
    OperationCode selectBySide(size_t count, const Point & p1, const Point & p2)
    {
        for (size_t i = 0; i < count; ++i)
        {
            EdgeCandidate & edge = candidates[i];
            edge.point = pointAfterTurn(operation(edge.code), p2);
            edge.side = Side<CS>::apply(p1, p2, edge.point);
        }

        /// The edges to the right come first.
        std::sort(candidates, candidates + count, [](const EdgeCandidate & left, const EdgeCandidate & right)
        {
            return std::tie(left.side, left.code) < std::tie(right.side, right.code);
        });

        if (candidates[0].side != candidates[1].side)
            return candidates[0].code;

        /// Several edges are on the same side: only they are compared with each other.
        size_t same_side_count = 2;
        while (same_side_count < count && candidates[same_side_count].side == candidates[0].side)
            ++same_side_count;

        /// Boost.Geometry orders these edges with `std::sort` and a comparison that is not always an ordering:
        /// the first edge of what `std::sort` makes of them is taken, see `SortLikeStd.h`. Where its behaviour is undefined
        /// (many edges and a comparison that is not an ordering of them), the choice is still deterministic.
        const bool is_collinear = candidates[0].side == 0;
        const SortLikeStdResult result = sortLikeStd(candidates, candidates + same_side_count, [&](const EdgeCandidate & left, const EdgeCandidate & right)
        {
            return is_collinear ? isCollinearEdgeBefore(left, right) : Side<CS>::apply(p2, left.point, right.point) == 1;
        });

        if (result != SortLikeStdResult::LikeStd && diagnostics)
            ++diagnostics->undefined_orders;
        return candidates[0].code;
    }

    /// `codes` are two or more edges from one node, in the ascending order.
    OperationCode selectTargetEdge(const OperationCode * codes, size_t count, const Point & p1, const Point & p2)
    {
        if (count == 2)
        {
            const TurnOperation & op0 = operation(codes[0]);
            const TurnOperation & op1 = operation(codes[1]);

            /// Two collinear edges to the same turn: either.
            if (op0.operation == TurnOperationType::Continue && op1.operation == TurnOperationType::Continue
                && op0.enriched.travels_to_ip_index == op1.enriched.travels_to_ip_index)
                return codes[0];

            if (is_union && turns[codes[0] >> 1].isClustered()
                && op0.operation == TurnOperationType::Union && op1.operation == TurnOperationType::Union
                && op0.enriched.rank == op1.enriched.rank)
            {
                /// Two edges of a cluster that leave it in the same direction.
                OperationCode result = 0;
                if (selectByIncoming(codes[0], codes[1], result))
                    return result;
                return isBetterCollinearForUnion(op0, op1) ? codes[0] : codes[1];
            }
        }

        for (size_t i = 0; i < count; ++i)
            candidates[i].code = codes[i];
        return selectBySide(count, p1, p2);
    }


    /// The walk.

    [[nodiscard]] bool isVisited(OperationCode code) const { return visited_stamps[code] == current_stamp; }

    void markVisited(OperationCode code)
    {
        if (visited_stamps[code] != current_stamp)
        {
            visited_stamps[code] = current_stamp;
            visited[visited_count] = code;
            ++visited_count;
        }
    }

    /// The operation is used by the ring. So are the operations of the other turns of its cluster
    /// that go along the same segment to the same turn: they are the same edge.
    void setVisited(OperationCode code)
    {
        markVisited(code);

        const size_t turn_index = code >> 1;
        if (!cluster_of_turn || cluster_of_turn[turn_index] < 0)
            return;

        const TurnCluster * cluster = node_clusters[cluster_of_turn[turn_index]];
        if (!cluster)
            return;

        charge(cancellation, cluster->turn_indices.size());
        const TurnOperation & op = operation(code);
        for (Int64 other_index : cluster->turn_indices)
        {
            if (static_cast<size_t>(other_index) == turn_index)
                continue;
            for (int j = 0; j < 2; ++j)
            {
                const TurnOperation & other_op = turns[other_index].operations[j];
                if (other_op.enriched.travels_to_ip_index == op.enriched.travels_to_ip_index && other_op.seg_id == op.seg_id)
                    markVisited(static_cast<OperationCode>(2 * other_index + j));
            }
        }
    }

    /// Goes from node to node until the walk returns to the node it started from (true),
    /// or it cannot go on, or it arrives to an edge that is used already (false).
    bool continueTraverse(Int64 component, Int64 start_node, Int64 target_node)
    {
        Int64 current_node = target_node;

        /// A walk cannot be longer than the number of turns. The limit is a defence against endless loops.
        for (size_t iteration = 0; iteration < turn_count; ++iteration)
        {
            const NodeTurns node_turns = turnsOfNode(current_node);
            const size_t target_count = targetNodes(node_turns, component, walk_targets);
            if (target_count == 0)
                return false;

            const size_t operation_count = operationsTo(current_node, walk_targets, target_count, node_operations);
            if (operation_count == 0)
                return false;

            const Point & turn_point = turns[*node_turns.begin()].point;

            OperationCode code = node_operations[0];
            if (operation_count > 1)
            {
                const Point last_point = data[points_size - 1];
                code = selectTargetEdge(node_operations, operation_count, last_point, turn_point);
            }

            if (isVisited(code) || finished[code])
                return false;

            appendNoCollinear(turn_point);
            setVisited(code);
            useVertices(code, false);

            const Int64 next_node = operations[code].target_node;
            if (next_node == start_node)
                return true;

            current_node = next_node;
        }
        return false;
    }

    /// Tries to make a ring that starts with an edge from `start_node` to `target_node`.
    void startTraverse(const Point & start_point, Int64 component, Int64 start_node, Int64 target_node)
    {
        const size_t operation_count = operationsTo(start_node, &target_node, 1, node_operations);

        /// The first edge that is not used by a ring yet and is in the component.
        size_t selected = 0;
        while (selected < operation_count
            && (finished[node_operations[selected]] || operations[node_operations[selected]].component != component))
            ++selected;
        if (selected == operation_count)
            return;
        const OperationCode code = node_operations[selected];

        ring_begin = points_size;
        appendNoCollinear(start_point);

        ++current_stamp;
        visited_count = 0;
        setVisited(code);

        const bool is_round_trip = start_node == target_node;
        useVertices(code, is_round_trip);

        const bool is_finished = is_round_trip || continueTraverse(component, start_node, target_node);
        if (!is_finished)
        {
            points_size = ring_begin;
            return;
        }

        appendNoCollinear(start_point);
        removeSpikesAtClosure();

        if (points_size - ring_begin >= 4)
        {
            checkRoom(ring_count, 2 * turn_count);
            ring_ends[ring_count] = points_size;
            ++ring_count;
        }
        else
            points_size = ring_begin;

        /// The edges are used even if the ring is too small to be kept.
        for (size_t i = 0; i < visited_count; ++i)
            finished[visited[i]] = 1;
    }

    /// Remembers that a walk from a cluster to a node in a component was tried. Returns false if it was tried already.
    bool registerClusterStart(Int64 cluster_node, Int64 target_node, Int64 component)
    {
        Int32 & head = cluster_start_heads[-cluster_node - 1];
        size_t passed = 0;
        Int32 i = head;
        for (; i != -1; i = cluster_starts[i].next, ++passed)
            if (cluster_starts[i].target_node == target_node && cluster_starts[i].component == component)
                break;
        charge(cancellation, passed);
        if (i != -1)
            return false;

        checkRoom(cluster_start_count, 2 * listed_turn_count);
        cluster_starts[cluster_start_count] = Start{target_node, component, head};
        head = static_cast<Int32>(cluster_start_count);
        ++cluster_start_count;
        return true;
    }

    void iterate()
    {
        for (size_t turn_index = 0; turn_index < turn_count; ++turn_index)
        {
            const Turn & turn = turns[turn_index];
            if (turn.discarded)
                continue;
            if (is_on_cycle && !is_on_cycle[turn_index])
                continue;

            const Int64 source_node = nodeOf(turn_index);
            const NodeTurns node_turns = turnsOfNode(source_node);

            /// The walks that were started from this turn, if it is a node by itself: (target node, component).
            /// The same walk is not tried twice: it gave a ring, or it cannot give one.
            Int64 turn_starts[4][2];
            size_t turn_start_count = 0;

            for (int j = 0; j < 2; ++j)
            {
                const OperationCode code = static_cast<OperationCode>(2 * turn_index + j);
                if (!turn.operations[j].enriched.startable || !operations[code].usable || finished[code])
                    continue;

                const Int64 component = operations[code].component;
                const size_t target_count = targetNodes(node_turns, component, start_targets);

                for (size_t k = 0; k < target_count; ++k)
                {
                    const Int64 target_node = start_targets[k];
                    if (source_node < 0)
                    {
                        if (!registerClusterStart(source_node, target_node, component))
                            continue;
                    }
                    else
                    {
                        bool found = false;
                        for (size_t i = 0; i < turn_start_count; ++i)
                            found |= turn_starts[i][0] == target_node && turn_starts[i][1] == component;
                        if (found)
                            continue;
                        checkRoom(turn_start_count, std::size(turn_starts));
                        turn_starts[turn_start_count][0] = target_node;
                        turn_starts[turn_start_count][1] = component;
                        ++turn_start_count;
                    }

                    startTraverse(turn.point, component, source_node, target_node);
                }
            }
        }
    }
};


/// Marks the operations that the rings of the traversal went along.
void markTraversed(Turns & turns, const UInt8 * finished_operations)
{
    for (size_t i = 0; i < turns.size(); ++i)
        for (int j = 0; j < 2; ++j)
            if (finished_operations[2 * i + j])
                turns[i].operations[j].enriched.is_traversed = true;
}

/// Marks the operations that the rings of the traversal went along, and finds what the turns tell about the rings
/// of the inputs: which of them cannot be in the result as they are.
void markTraversedAndSetRingFlags(
    OverlayType type, const ArealGeometry & geometry1, const ArealGeometry & geometry2, Turns & turns, const UInt8 * finished_operations,
    UInt8 * flags1, UInt8 * flags2)
{
    using Detail::RingHasBlockedTurn;
    using Detail::RingHasTraversedTurn;

    /// Turns of rings that do not exist change nothing.
    UInt8 no_ring = 0;
    auto flags_of = [&](const SegmentId & seg_id) -> UInt8 &
    {
        Int64 position = -1;
        if (seg_id.source_index == 0)
            position = geometry1.ringPosition(seg_id.multi_index, seg_id.ring_index);
        else if (seg_id.source_index == 1)
            position = geometry2.ringPosition(seg_id.multi_index, seg_id.ring_index);
        if (position < 0)
            return no_ring;
        return seg_id.source_index == 0 ? flags1[position] : flags2[position];
    };

    for (size_t turn_index = 0; turn_index < turns.size(); ++turn_index)
    {
        Turn & turn = turns[turn_index];
        for (int i = 0; i < 2; ++i)
        {
            TurnOperation & op = turn.operations[i];
            if (finished_operations[2 * turn_index + i])
                op.enriched.is_traversed = true;
            if (!op.enriched.is_traversed)
                continue;

            flags_of(op.seg_id) |= RingHasTraversedTurn;

            /// The other boundary goes along the same line: it is a part of the ring of the result too.
            if (op.operation == TurnOperationType::Continue)
                flags_of(turn.operations[1 - i].seg_id) |= RingHasTraversedTurn;
        }
    }

    const bool is_union = type == OverlayType::Union;
    const TurnOperationType opposite_operation = is_union ? TurnOperationType::Intersection : TurnOperationType::Union;

    for (const Turn & turn : turns)
    {
        const bool is_self = turn.isSelf();

        /// Discarded turns of a geometry with itself and start turns do not exclude the ring.
        if (turn.discarded && (turn.method == TurnMethod::Start || is_self))
            continue;

        for (int i = 0; i < 2; ++i)
        {
            const TurnOperation & op = turn.operations[i];
            const TurnOperation & other_op = turn.operations[1 - i];
            UInt8 & flags = flags_of(op.seg_id);

            /// A turn that a ring of an intersection went through does not exclude the rings. It happens rarely,
            /// when because of rounding there is only one turn (of the start of a ring) instead of two.
            const bool can_block = is_union || !(op.enriched.is_traversed || other_op.enriched.is_traversed);

            /// A ring that meets the other geometry is not in the result as it is.
            if (!is_self && can_block)
            {
                flags |= RingHasBlockedTurn;
                continue;
            }

            if (is_union && turn.anyBlocked())
                flags |= RingHasBlockedTurn;

            if (flags & (RingHasTraversedTurn | RingHasBlockedTurn))
                continue;

            /// A ring that touches another ring of its own geometry with an operation of the other type
            /// (but not if both operations are such).
            if (op.operation == opposite_operation && can_block && !(turn.both(opposite_operation) && is_self))
                flags |= RingHasBlockedTurn;
        }
    }
}

/// Removes from the output what was added to it, if the algorithm fails.
class OutputGuard
{
public:
    explicit OutputGuard(FlatMultiPolygon & output_)
        : output(output_), points_size(output_.points.size()), rings_size(output_.ring_ends.size()), polygons_size(output_.polygon_ends.size())
    {
    }

    ~OutputGuard()
    {
        if (!committed)
        {
            output.points.resize(points_size);
            output.ring_ends.resize(rings_size);
            output.polygon_ends.resize(polygons_size);
        }
    }

    void commit() { committed = true; }

private:
    FlatMultiPolygon & output;
    size_t points_size;
    size_t rings_size;
    size_t polygons_size;
    bool committed = false;
};

}


template <typename CS>
void traverseAndAssemble(OverlayType type, const ArealGeometry & geometry1, const ArealGeometry & geometry2,
    bool reverse1, bool reverse2, Turns & turns, const TurnClusters & clusters, FlatMultiPolygon & output,
    OverlayInputKinds kinds, CancellationBudget * cancellation)
{
    Scratch scratch;
    OutputGuard guard(output);

    /// The rings of the traversal are written after the points of the output, and stay there if they are the result.
    const size_t staging_begin = output.points.size();
    std::span<const size_t> traversed_ring_ends;
    UInt8 * ring_flags1 = nullptr;
    UInt8 * ring_flags2 = nullptr;

    if (!turns.empty())
    {
        Traverser<CS> traverser(type, geometry1, geometry2, reverse1, reverse2, turns, clusters, kinds, output.points, scratch, cancellation);
        traverser.run();
        traversed_ring_ends = traverser.ringEnds();

        ring_flags1 = scratch.allocateFilled<UInt8>(geometry1.ringCount(), 0);
        ring_flags2 = scratch.allocateFilled<UInt8>(geometry2.ringCount(), 0);
        markTraversedAndSetRingFlags(type, geometry1, geometry2, turns, traverser.finishedOperations(), ring_flags1, ring_flags2);
    }

    Detail::assembleRings<CS>(type, geometry1, geometry2, ring_flags1, ring_flags2, traversed_ring_ends, staging_begin, scratch, output, cancellation);
    guard.commit();
}

template <typename CS>
void Detail::traverseRings(OverlayType type, const ArealGeometry & geometry1, const ArealGeometry & geometry2,
    bool reverse1, bool reverse2, Turns & turns, const TurnClusters & clusters, FlatMultiLineString & rings,
    OverlayInputKinds kinds, TraverseDiagnostics * diagnostics)
{
    if (turns.empty())
        return;

    Scratch scratch;
    const size_t old_size = rings.points.size();
    try
    {
        Traverser<CS> traverser(type, geometry1, geometry2, reverse1, reverse2, turns, clusters, kinds, rings.points, scratch, nullptr, diagnostics);
        traverser.run();
        markTraversed(turns, traverser.finishedOperations());
        for (size_t ring_end : traverser.ringEnds())
            rings.line_ends.push_back(ring_end);
    }
    catch (...)
    {
        rings.points.resize(old_size);
        throw;
    }
}

template <typename CS>
bool overlayWithEmptyInput(OverlayType type, const ArealGeometry & geometry1, const ArealGeometry & geometry2,
    bool /*reverse1*/, bool /*reverse2*/, FlatMultiPolygon & output, CancellationBudget * cancellation)
{
    const bool is_empty1 = geometry1.empty();
    const bool is_empty2 = geometry2.empty();
    if (!is_empty1 && !is_empty2)
        return false;

    /// The union is the other geometry, the difference is the first geometry, the intersection is empty.
    if ((is_empty1 && is_empty2) || type == OverlayType::Intersection || (type == OverlayType::Difference && is_empty1))
        return true;

    Scratch scratch;
    OutputGuard guard(output);
    Detail::assembleRings<CS>(type, geometry1, geometry2, nullptr, nullptr, {}, output.points.size(), scratch, output, cancellation);
    guard.commit();
    return true;
}

template void traverseAndAssemble<Cartesian>(
    OverlayType, const ArealGeometry &, const ArealGeometry &, bool, bool, Turns &, const TurnClusters &, FlatMultiPolygon &, OverlayInputKinds, CancellationBudget *);
template bool overlayWithEmptyInput<Cartesian>(OverlayType, const ArealGeometry &, const ArealGeometry &, bool, bool, FlatMultiPolygon &, CancellationBudget *);
template void Detail::traverseRings<Cartesian>(
    OverlayType, const ArealGeometry &, const ArealGeometry &, bool, bool, Turns &, const TurnClusters &, FlatMultiLineString &, OverlayInputKinds,
    Detail::TraverseDiagnostics *);

template void traverseAndAssemble<Spherical>(
    OverlayType, const ArealGeometry &, const ArealGeometry &, bool, bool, Turns &, const TurnClusters &, FlatMultiPolygon &, OverlayInputKinds, CancellationBudget *);
template bool overlayWithEmptyInput<Spherical>(OverlayType, const ArealGeometry &, const ArealGeometry &, bool, bool, FlatMultiPolygon &, CancellationBudget *);
template void Detail::traverseRings<Spherical>(
    OverlayType, const ArealGeometry &, const ArealGeometry &, bool, bool, Turns &, const TurnClusters &, FlatMultiLineString &, OverlayInputKinds,
    Detail::TraverseDiagnostics *);

}

}
