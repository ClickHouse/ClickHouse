#include <Processors/QueryPlan/Optimizations/joinOrderAlgorithms.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/joinOrderBitSet.h>
#include <Processors/QueryPlan/Optimizations/joinOrderCommon.h>
#include <Processors/QueryPlan/Optimizations/joinOrderDP.h>

#include <Common/Exception.h>
#include <IO/Operators.h>
#include <Interpreters/JoinOperator.h>

#include <algorithm>
#include <cmath>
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

/// Whether `left` and `right` are joined only by a part of a key the query wrote: every equality in `edges` that connects
/// them comes from an `ON` clause with another equality between the two sides of that join that waits for a relation that
/// is not joined yet, as `b.y = c.y` in `a JOIN b ON a.x = b.x JOIN c ON a.x = c.x AND b.y = c.y` for `b` and `c`.
/// An equality does not wait when its equivalence class already connects `left` and `right`.
/// A part that covers the sorting key of a table is likely unique in it, so it counts as a key of its own.
bool joinsByPartOfKey(
    const QueryGraph & query_graph, const VectorWithMemoryTracking<JoinActionRef *> & edges, const BitSet & left, const BitSet & right)
{
    if (query_graph.edge_conflict_ops.size() != query_graph.edges.size())
        return false;

    const BitSet joined = left | right;

    /// A constant column distinguishes no rows, so the key of its table is complete without it. When the table of
    /// the constant is not joined yet, the other column may still be a part of the key of a joined table.
    auto is_key_equality = [&](const JoinActionRef & edge)
    {
        auto [op, lhs, rhs] = edge.asBinaryPredicate();
        if (op != JoinConditionOperator::Equals && op != JoinConditionOperator::NullSafeEquals)
            return false;
        const bool lhs_constant = query_graph.isConstantColumn(lhs);
        const bool rhs_constant = query_graph.isConstantColumn(rhs);
        if (lhs_constant == rhs_constant)
            return !lhs_constant;
        return !isSubsetOf((lhs_constant ? lhs : rhs).getSourceRelations(), joined);
    };

    auto connected_by_equivalence = [&](const JoinActionRef & edge)
    {
        auto [op, lhs, rhs] = edge.asBinaryPredicate();
        if (op != JoinConditionOperator::Equals)
            return false;
        auto equiv_class = query_graph.column_equivalences.getClass(lhs.resolveAliases());
        if (!equiv_class || equiv_class != query_graph.column_equivalences.getClass(rhs.resolveAliases()))
            return false;
        auto has_member_in = [&](const BitSet & relations)
        {
            return std::ranges::any_of(*equiv_class, [&](const auto & member)
            {
                auto relation = member.getSourceRelations().getSingleBit();
                return relation && relations.test(*relation);
            });
        };
        return has_member_in(left) && has_member_in(right);
    };

    const auto left_relation = left.getSingleBit();
    const auto right_relation = right.getSingleBit();
    NameSet left_columns;
    NameSet right_columns;
    bool has_part_of_key = false;
    for (const auto * edge : edges)
    {
        if (!connects(edge, left, right) || !is_key_equality(*edge))
            continue;

        const size_t op_index = query_graph.edge_conflict_ops[static_cast<size_t>(edge - query_graph.edges.data())];
        if (op_index >= query_graph.conflict_ops.size())
            return false;
        const auto & op = query_graph.conflict_ops[op_index];
        bool is_part = false;
        for (size_t i = 0; i < query_graph.edges.size() && !is_part; ++i)
        {
            const auto & other = query_graph.edges[i];
            is_part = other && query_graph.edge_conflict_ops[i] == op_index && !isSubsetOf(other.getSourceRelations(), joined)
                && connects(&other, op.left, op.right) && is_key_equality(other) && !connected_by_equivalence(other);
        }

        if (!is_part)
            return false;
        has_part_of_key = true;

        auto predicate = edge->asBinaryPredicate();
        for (const auto & argument : {std::get<1>(predicate), std::get<2>(predicate)})
        {
            const auto column = argument.resolveAliases();
            const auto relation = column.getSourceRelations().getSingleBit();
            if (relation && relation == left_relation)
                left_columns.insert(column.getColumnName());
            else if (relation && relation == right_relation)
                right_columns.insert(column.getColumnName());
        }
    }
    if (!has_part_of_key)
        return false;

    auto covers_sorting_key = [&](const auto & relation, const NameSet & columns)
    {
        return relation && !columns.empty() && query_graph.covers_sorting_key && query_graph.covers_sorting_key(*relation, columns);
    };
    return !covers_sorting_key(left_relation, left_columns) && !covers_sorting_key(right_relation, right_columns);
}

/// The rows of a join by a part of a key without column statistics. An equi-join without NDV is estimated at its larger
/// input, as if the key of the smaller one were unique. A part of a key repeats: it is taken to have the square root of
/// the distinct values of the whole key. So a much smaller input still makes the join cheap, and inputs of similar
/// sizes make it a many-to-many join.
double estimateRowsJoinedByPartOfKey(UInt64 left_rows, UInt64 right_rows)
{
    const auto smaller = static_cast<double>(std::min(left_rows, right_rows));
    const auto larger = static_cast<double>(std::max(left_rows, right_rows));
    return std::max(larger, smaller * std::sqrt(larger));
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

    /// The cost of a join with a relation without a row count does not follow the equi-join estimate, so it must not
    /// compete with a raised one.
    const bool all_row_counts_known = std::ranges::all_of(query_graph.relation_stats, [](const auto & rel) { return rel.estimated_rows.has_value(); });

    VectorWithMemoryTracking<JoinActionRef *> applied_edges;
    /// Iteratively join components until we have a single plan
    while (components.size() > 1)
    {
        std::shared_ptr<DPJoinEntry> best_plan = nullptr;
        bool best_plan_equi_connected = false;
        double best_plan_comparison_cost = 0;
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

                auto selectivity = computeSelectivity(query_graph, dp_table, expression_selectivity, edges, left->relations, right->relations);
                auto current_cost = computeJoinCost(left, right, selectivity);
                /// Only the choice of the pair uses the raised estimate, the plan keeps the cost all the algorithms share.
                double comparison_cost = current_cost;
                if (all_row_counts_known && selectivity.assumesUniqueKey() && left->estimated_rows && right->estimated_rows
                    && joinsByPartOfKey(query_graph, edges, left->relations, right->relations))
                    comparison_cost = left->cost + right->cost + estimateRowsJoinedByPartOfKey(*left->estimated_rows, *right->estimated_rows);

                /// An equi-connected pair always supersedes one without an equi key, regardless of
                /// cost: without an equi predicate the cost estimate is essentially a cross product
                /// (a relation without a row estimate makes it look arbitrarily small), so such a
                /// pair that happened to be evaluated first must not shadow valid equi-joined plans.
                if (!best_plan || (equi_connected && !best_plan_equi_connected)
                    || (equi_connected == best_plan_equi_connected && comparison_cost < best_plan_comparison_cost))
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
                    best_plan_comparison_cost = comparison_cost;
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
