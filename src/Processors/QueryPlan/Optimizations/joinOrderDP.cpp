#include <Processors/QueryPlan/Optimizations/joinOrderDP.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Interpreters/JoinOperator.h>
#include <IO/Operators.h>

#include <ranges>

namespace DB
{

/// Checks if predicate has sources from both left and right sets
bool connects(const JoinActionRef * predicate, const BitSet & left, const BitSet & right)
{
    const auto & participating = predicate->getSourceRelations();
    return areIntersecting(participating, left) && areIntersecting(participating, right);
}

bool hasEquiConnection(const VectorWithMemoryTracking<JoinActionRef *> & edges, const BitSet & left, const BitSet & right)
{
    for (const auto * edge : edges)
    {
        auto [op, lhs, rhs] = edge->asBinaryPredicate();
        if (op != JoinConditionOperator::Equals && op != JoinConditionOperator::NullSafeEquals)
            continue;
        const auto & sources = edge->getSourceRelations();
        if ((sources & left) && (sources & right))
            return true;
    }
    return false;
}

DPJoinEntryPtr evaluateJoin(
    const QueryGraph & query_graph,
    PlanMemo & dp_table,
    SelectivityCache & expression_selectivity,
    const DPJoinEntryPtr & left,
    const DPJoinEntryPtr & right,
    JoinKind join_kind,
    VectorWithMemoryTracking<JoinActionRef *> & predicates,
    LoggerPtr log)
{
    auto selectivity = computeSelectivity(
        query_graph, dp_table, expression_selectivity, predicates,
        left->relations, right->relations, left->estimated_rows, right->estimated_rows);
    auto new_cost = computeJoinCost(left, right, selectivity);

    const BitSet combined_rels = left->relations | right->relations;
    auto current_best = dp_table.find(combined_rels);
    if (current_best != dp_table.end() && new_cost >= current_best->second->cost)
        return nullptr;

    /// Transitively connected pairs are inner joins; their predicate is synthesized later.
    bool connected = !predicates.empty()
        || query_graph.areTransitivelyConnected(left->relations, right->relations);
    auto effective_kind = (connected && join_kind == JoinKind::Cross) ? JoinKind::Inner : join_kind;
    auto cardinality = estimateJoinCardinality(left, right, selectivity, effective_kind);
    JoinOperator join_operator(
        effective_kind, JoinStrictness::All, JoinLocality::Unspecified,
        std::ranges::to<VectorWithMemoryTracking<JoinActionRef>>(predicates | std::views::transform([](const auto * p) { return *p; })));
    auto new_entry = std::make_shared<DPJoinEntry>(
        left, right, new_cost, selectivity.reported_value, cardinality, std::move(join_operator));
    new_entry->selectivity_assumes_unique_key = selectivity.assumesUniqueKey();

    LOG_TEST(log, "New best plan for '{}' as '{} JOIN {}', cost: {}, cardinality: {}, operator: {}",
        new_entry->dump(), left->dump(), right->dump(),
        new_entry->cost, new_entry->estimated_rows ? toString(*new_entry->estimated_rows) : "unknown",
        new_entry->join_operator.dump());

    dp_table[combined_rels] = new_entry;
    return new_entry;
}

}
