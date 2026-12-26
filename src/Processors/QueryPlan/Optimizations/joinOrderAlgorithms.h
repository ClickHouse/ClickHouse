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

DPJoinEntryPtr solveDPSubJoinOrder(QueryGraph & query_graph);

/// DPsub over the joins of the written tree, with their inputs as written: it chooses their methods and not their order.
/// Returns its plan of each of the relation sets, nullptr for a set that it does not plan, or whose joins it would give
/// other predicates than their ON clauses have.
VectorWithMemoryTracking<DPJoinEntryPtr> solveDPSubWrittenJoinOrder(QueryGraph & query_graph, const VectorWithMemoryTracking<BitSet> & relation_sets);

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
