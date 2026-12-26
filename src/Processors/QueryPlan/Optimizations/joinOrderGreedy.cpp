#include <Processors/QueryPlan/Optimizations/joinOrderAlgorithms.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/joinOrderBitSet.h>
#include <Processors/QueryPlan/Optimizations/joinOrderCommon.h>
#include <Processors/QueryPlan/Optimizations/joinOrderDP.h>
#include <Processors/QueryPlan/RelationEstimateInfo.h>

#include <Common/Exception.h>
#include <IO/Operators.h>
#include <Interpreters/JoinOperator.h>

#include <algorithm>
#include <deque>
#include <ranges>
#include <fmt/ranges.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Whether the conditions in `edges` that connect `left` and `right` are a whole condition of a join of the query.
/// Returns false when they are only a part of one: another conjunct of the same `ON` clause waits for a relation
/// that is not joined yet, as `b.y = c.y` in `a JOIN b ON a.x = b.x JOIN c ON a.x = c.x AND b.y = c.y` for `b` and `c`.
/// Such a part can be much less selective than the condition the query wrote.
bool joinsByWholeWrittenCondition(
    const QueryGraph & query_graph, const VectorWithMemoryTracking<JoinActionRef *> & edges, const BitSet & left, const BitSet & right)
{
    if (query_graph.edge_conflict_ops.size() != query_graph.edges.size())
        return true;

    const BitSet joined = left | right;
    bool has_part_of_condition = false;
    for (const auto * edge : edges)
    {
        if (!connects(edge, left, right))
            continue;

        const size_t op_index = query_graph.edge_conflict_ops[static_cast<size_t>(edge - query_graph.edges.data())];
        bool is_whole = true;
        for (size_t i = 0; i < query_graph.edges.size() && is_whole; ++i)
        {
            const auto & other = query_graph.edges[i];
            if (other && query_graph.edge_conflict_ops[i] == op_index && !isSubsetOf(other.getSourceRelations(), joined))
                is_whole = false;
        }

        if (is_whole)
            return true;
        has_part_of_condition = true;
    }
    return !has_part_of_condition;
}

class GreedyJoinOrderOptimizer
{
public:
    explicit GreedyJoinOrderOptimizer(QueryGraph & query_graph_)
        : query_graph(query_graph_)
    {
    }

    DPJoinEntryPtr solve();

private:
    QueryGraph & query_graph;
    SelectivityCache expression_selectivity;
    PlanMemo dp_table;
    LoggerPtr log = DB::getJoinOrderOptimizerLogger();
};

DPJoinEntryPtr GreedyJoinOrderOptimizer::solve()
{
    /// Discard any partial state left by an earlier algorithm in the fallback chain
    /// (e.g. `dphyp,greedy`) so cost-model lookups via `getColumnStats` only see
    /// entries built by this run. `expression_selectivity` is cleared along with
    /// `dp_table` because multi-relation predicates resolve NDV through it.
    dp_table.clear();
    expression_selectivity.clear();

    DequeWithMemoryTracking<std::shared_ptr<DPJoinEntry>> components;
    for (size_t i = 0; i < query_graph.relation_stats.size(); ++i)
    {
        const auto & rel = query_graph.relation_stats[i];
        components.push_back(std::make_shared<DPJoinEntry>(i, rel.estimated_rows, rel.column_stats));
    }

    /// Relations whose joins are estimated without column statistics: the estimates cannot tell a join by a part of
    /// a written condition from a join by the whole of it. Empty when a relation has no row count: the cost of its
    /// joins does not follow the equi-join estimate, and all the pairs are then compared by cost only.
    BitSet relations_without_statistics;
    for (size_t i = 0; i < query_graph.relation_stats.size(); ++i)
    {
        const auto & rel = query_graph.relation_stats[i];
        if (!rel.estimated_rows)
        {
            relations_without_statistics = {};
            break;
        }
        if (isMissingStatisticsSource(rel.source))
            relations_without_statistics.set(i);
    }

    VectorWithMemoryTracking<JoinActionRef *> applied_edges;
    /// Iteratively join components until we have a single plan
    while (components.size() > 1)
    {
        std::shared_ptr<DPJoinEntry> best_plan = nullptr;
        bool best_plan_equi_connected = false;
        bool best_plan_whole_condition = false;
        bool best_plan_connected = false;
        size_t best_i = 0;
        size_t best_j = 0;

        /// Try all pairs of components
        for (size_t i = 0; i < components.size(); i++)
        {
            for (size_t j = i + 1; j < components.size(); j++)
            {
                auto left = components[i];
                auto right = components[j];

                auto join_kind = isValidJoinOrder(query_graph, left->relations, right->relations);
                if (!join_kind)
                    continue;

                auto edges = getApplicableExpressions(query_graph, left->relations, right->relations);
                bool transitively_connected = query_graph.areTransitivelyConnected(left->relations, right->relations);
                bool equi_connected = hasEquiConnection(edges, left->relations, right->relations) || transitively_connected;
                bool connected = equi_connected
                    || std::ranges::any_of(edges, [&](const auto * e) { return connects(e, left->relations, right->relations); });
                if (!connected && best_plan)
                    continue;

                /// Without column statistics, a pair joined by a whole condition of the query supersedes a pair joined
                /// by a part of one, regardless of cost: an equi-join without NDV is estimated at its larger input,
                /// however few distinct values the part of the key has.
                const bool whole_condition = !areIntersecting(relations_without_statistics, left->relations | right->relations)
                    || joinsByWholeWrittenCondition(query_graph, edges, left->relations, right->relations);

                auto selectivity = computeSelectivity(query_graph, dp_table, expression_selectivity, edges, left->relations, right->relations);
                auto current_cost = computeJoinCost(left, right, selectivity);
                /// An equi-connected pair always supersedes one without an equi key, regardless of
                /// cost: without an equi predicate the cost estimate is essentially a cross product
                /// (a relation without a row estimate makes it look arbitrarily small), so such a
                /// pair that happened to be evaluated first must not shadow valid equi-joined plans.
                /// A pair without any condition has none to be a part of, so it is compared by cost, as before.
                const bool same_rank = equi_connected == best_plan_equi_connected
                    && (!best_plan_connected || whole_condition == best_plan_whole_condition);
                if (!best_plan || (equi_connected && !best_plan_equi_connected)
                    || (equi_connected == best_plan_equi_connected && whole_condition && !best_plan_whole_condition)
                    || (same_rank && current_cost < best_plan->cost))
                {
                    if (join_kind == JoinKind::Inner && edges.empty() && !transitively_connected)
                        join_kind = JoinKind::Cross;
                    auto cardinality = estimateJoinCardinality(left, right, selectivity, join_kind.value());
                    JoinOperator join_operator(join_kind.value(), JoinStrictness::All, JoinLocality::Unspecified);
                    bool is_inner_step = isInner(join_kind.value()) || isCrossOrComma(join_kind.value());
                    for (const auto * e : edges)
                    {
                        /// A filter predicate applied at an outer join step must not go to the
                        /// ON clause, where it would affect matching instead of filtering and
                        /// let non-matching rows of the preserved side survive NULL-extended.
                        /// Apply it after the join instead.
                        if (is_inner_step || query_graph.outer_join_conditions.contains(*e))
                            join_operator.expression.push_back(*e);
                        else
                            join_operator.residual_filter.push_back(*e);
                    }
                    applied_edges = std::move(edges);
                    best_plan = std::make_shared<DPJoinEntry>(
                        left, right, current_cost, selectivity.reported_value, cardinality, std::move(join_operator));
                    best_plan->selectivity_assumes_unique_key = selectivity.assumesUniqueKey();
                    best_plan_equi_connected = equi_connected;
                    best_plan_whole_condition = whole_condition;
                    best_plan_connected = connected;
                    best_i = i;
                    best_j = j;
                }
            }
        }

        /// The loop above accepts any pair passing isValidJoinOrder, even an unconnected
        /// one (which becomes a cross product), as long as no best plan exists yet. So
        /// reaching this point means no pair of components can be joined at all: the
        /// outer join restrictions are stuck. This cannot happen for a query graph built
        /// from a well-formed join tree: required partner sets follow the original tree's
        /// scoping, so the original join order always remains valid.
        if (!best_plan)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "No valid join pair found among components [{}], the outer join restrictions cannot be satisfied",
                fmt::join(components | std::views::transform([](const auto & c) { return c->dump(); }), ", "));

        LOG_TEST(log, "Best plan for '{}' as '{} JOIN {}', cost: {}, cardinality: {}, join operator: {}",
            best_plan->dump(), best_plan->left->dump(), best_plan->right->dump(),
            best_plan->cost, best_plan->estimated_rows ? toString(*best_plan->estimated_rows) : "unknown",
            best_plan->join_operator.dump());

        /// replace the two components with the best plan
        components.erase(components.begin() + std::max(best_i, best_j));
        components.erase(components.begin() + std::min(best_i, best_j));
        components.push_front(best_plan);
        dp_table[best_plan->relations] = best_plan;

        for (auto * edge : applied_edges)
            *edge = nullptr;
    }

    for (auto * edge : applied_edges)
        *edge = nullptr;

    auto non_applied_edges = std::views::filter(query_graph.edges, [](auto & edge) { return bool(edge); });
    if (!non_applied_edges.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Some expressions was not applied: [{}]",
            fmt::join(non_applied_edges | std::views::take(5) | std::views::transform(&JoinActionRef::dump), ", "));

    return components.at(0);
}

}

DPJoinEntryPtr solveGreedyJoinOrder(QueryGraph & query_graph)
{
    return GreedyJoinOrderOptimizer(query_graph).solve();
}

}
