#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Names.h>
#include <base/types.h>

#include <memory>

namespace DB
{

class IQueryPlanStep;

/// The distributed form of a plan that a client gave as a plan document: the tree of the document's operators
/// with the exchanges between them. The plan that the optimizer gets has the operators only. After the search,
/// the optimizer walks this tree and the memo together and takes, for each memo group, the alternative that
/// this tree has in that place (see `pinPlanShape`), so the plan it builds has the exchanges where the document
/// has them, and the document is refused when the memo has no such plan.
///
/// A document with sets for `IN` has more than one tree: the tree of the result and one tree for each set. The
/// optimizer gets the plan of each tree on its own, and the walk starts at the node of the first step of that plan.
struct PlanShape
{
    enum class NodeKind : uint8_t
    {
        Read,
        /// All steps of the node do its work, so an exchange cannot move below any of them.
        Project,
        /// A node that makes aggregation states, and the node that merges them. In the plan that the optimizer
        /// gets, the two nodes are one aggregation.
        PartialAggregate,
        FinalAggregate,
        /// A node that sorts the rows of each node of the cluster and keeps the first of them, and the node that
        /// merges these rows. In the plan that the optimizer gets, the two nodes are one sort with a limit.
        PartialSort,
        FinalSort,
        /// Sorts the rows of its input by the partition keys and the order of the window, also when the rows come
        /// from an exchange.
        Window,
        /// Every other operator: filter, join, one-phase aggregation, sort, limit.
        Operator,
        Exchange,
    };

    enum class ReadMode : uint8_t
    {
        Single,
        Parallel,
        Replicated,
    };

    enum class ExchangeKind : uint8_t
    {
        Gather,
        Shuffle,
        Broadcast,
        Scatter,
    };

    struct Node
    {
        /// The id of the node in the document, for messages.
        String id;
        NodeKind kind = NodeKind::Operator;
        ReadMode read_mode = ReadMode::Single;
        ExchangeKind exchange_kind = ExchangeKind::Gather;
        Names exchange_keys;
        /// A gather that merges the rows of the nodes of the cluster in the order that they have.
        bool merges_sorted_rows = false;
        /// A `Window` node whose input is a `Window` node that gives the rows in the needed order. The plan of the
        /// node then has no sort of its input.
        bool takes_order_of_input = false;
        /// Positions in `nodes`.
        VectorWithMemoryTracking<size_t> inputs;
    };

    VectorWithMemoryTracking<Node> nodes;

    /// The node that each step of the plan was built for. An exchange node has no steps.
    UnorderedMapWithMemoryTracking<const IQueryPlanStep *, size_t> owner_of_step;
};

using PlanShapePtr = std::shared_ptr<const PlanShape>;

}
