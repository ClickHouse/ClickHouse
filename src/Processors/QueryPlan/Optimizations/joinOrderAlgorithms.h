#pragma once

#include <Processors/QueryPlan/Optimizations/joinOrder.h>

#include <functional>
#include <memory>

namespace DB
{

/// The largest number of relations DPsub plans; a larger join graph goes to the next algorithm.
inline constexpr size_t DPSUB_MAX_RELATIONS = 12;

class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;

LoggerPtr getJoinOrderOptimizerLogger();

DPJoinEntryPtr solveGreedyJoinOrder(QueryGraph & query_graph);

/// A join tree that the search must build.
struct ForcedJoinTree
{
    /// Each join by the relations of its two sides, the lowest joins first.
    VectorWithMemoryTracking<std::pair<BitSet, BitSet>> joins;

    /// Set by a search that could not build the tree: the lowest join that it could not build, and whether it was refused by
    /// the join kinds of the query (otherwise no join condition connected the two sides).
    std::optional<size_t> refused_join;
    bool refused_by_join_kinds = false;
};

/// With `forced_tree` the search builds only the joins of that tree, with either side on the left, and returns null
/// when it cannot build the tree.
DPJoinEntryPtr solveDPSubJoinOrder(QueryGraph & query_graph, ForcedJoinTree * forced_tree = nullptr);

DPJoinEntryPtr solveDPSizeJoinOrder(
    QueryGraph & query_graph,
    UInt64 max_searched_plans,
    QueryStatusPtr query_status,
    std::function<bool()> interactive_cancel_callback);

DPJoinEntryPtr solveDPHypJoinOrder(
    QueryGraph & query_graph,
    UInt64 max_searched_plans,
    QueryStatusPtr query_status,
    std::function<bool()> interactive_cancel_callback);

}
