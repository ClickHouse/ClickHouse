#include <Processors/QueryPlan/Optimizations/joinOrderBitSet.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <algorithm>
#include <unordered_set>

namespace DB
{

std::optional<JoinKind> isValidJoinOrder(
    const QueryGraph & query_graph,
    const BitSet & left_mask,
    const BitSet & right_mask)
{
    auto check = [&](const auto & lhs, const auto & rhs) -> std::optional<JoinKind>
    {
        auto rel_id = lhs.getSingleBit();
        if (rel_id.has_value())
        {
            auto it = query_graph.join_kinds.find(rel_id.value());
            if (it != query_graph.join_kinds.end())
            {
                if (isSubsetOf(it->second.first, rhs))
                    return it->second.second;
                return {};
            }
        }
        return JoinKind::Inner;
    };

    JoinKind left_join_type = JoinKind::Inner;
    JoinKind right_join_type = JoinKind::Inner;

    if (auto res = check(left_mask, right_mask))
    {
        /// When original join stored a Left/Full kind for the left relation,
        /// and it now appears on the left side of reordered join, reverse the kind
        left_join_type = isLeftOrFull(res.value()) ? reverseJoinKind(res.value()) : res.value();
    }
    else
        return {};

    if (auto res = check(right_mask, left_mask))
        right_join_type = isRightOrFull(res.value()) ? reverseJoinKind(res.value()) : res.value();
    else
        return {};

    if (left_join_type == JoinKind::Inner)
        return right_join_type;
    if (right_join_type == JoinKind::Inner)
        return left_join_type;
    /// Allow FULL join as it's restricted to table swapping and no reordering
    if (left_join_type == JoinKind::Full && right_join_type == JoinKind::Full)
        return JoinKind::Full;

    /// Conflict, join is not possible:
    /// FROM t1 LEFT JOIN t2 LEFT JOIN t3
    /// t1 -> Inner, t2 -> Left, t3 -> Left
    /// Cannot do (t2 x t3)
    return {};
}

VectorWithMemoryTracking<JoinActionRef *> getApplicableExpressions(
    QueryGraph & query_graph,
    const BitSet & left,
    const BitSet & right)
{
    VectorWithMemoryTracking<JoinActionRef *> applicable;

    BitSet joined_rels = left | right;
    for (auto & edge : query_graph.edges)
    {
        if (!edge)
            continue;
        const auto & edge_sources = edge.getSourceRelations();
        if (!isSubsetOf(edge_sources, joined_rels))
            continue;

        auto pin_it = query_graph.outer_join_conditions.find(edge);
        if (pin_it != query_graph.outer_join_conditions.end())
        {
            /// ON-clause predicates of an outer join can be applied only when the
            /// null-supplying relation is joined. That relation appears as a singleton
            /// on one side of the join step (enforced by isValidJoinOrder), so the
            /// predicate becomes applicable exactly at that step.
            if (!isSubsetOf(pin_it->second, joined_rels))
                continue;
        }

        applicable.push_back(&edge);
    }
    return applicable;
}

namespace
{

/// Effective NDV of an equivalence class on one side of a join: take `max` across columns of the
/// same relation (not yet equated), then `min` across distinct relations already joined on `side`.
std::optional<ColumnDistinctValues> classSideDistinctValues(
    const QueryGraph & query_graph,
    const PlanMemo & dp_table,
    const EquivalenceClasses<JoinActionRef>::Class & equiv_class,
    const BitSet & side)
{
    VectorWithMemoryTracking<std::pair<UInt64, ColumnDistinctValues>> per_relation;
    for (const auto & member : equiv_class)
    {
        auto relation = member.getSourceRelations().getSingleBit();
        if (!relation || !side.test(*relation))
            continue;
        auto stats = getColumnStats(query_graph, dp_table, member.getSourceRelations(), member.getColumnName());
        auto it = std::ranges::find(per_relation, *relation, &std::pair<UInt64, ColumnDistinctValues>::first);
        if (it == per_relation.end())
        {
            per_relation.emplace_back(*relation, stats);
        }
        else
        {
            if (stats.ndv)
                it->second.ndv = std::max(it->second.ndv.value_or(0), *stats.ndv);
            it->second.upper_bound = std::max(it->second.upper_bound, stats.upper_bound);
        }
    }
    if (per_relation.empty())
        return std::nullopt;
    NarrowedDistinctValues narrowed;
    for (const auto & [_, stats] : per_relation)
        narrowed.add(stats);
    return narrowed.result();
}

}

/// Compute selectivity combining direct edges and transitive equivalence classes.
/// Direct edges and transitive equivalences may cover different columns between
/// the two relation sets, so both contribute to the overall selectivity.
SelectivityEstimate computeSelectivity(
    const QueryGraph & query_graph,
    const PlanMemo & dp_table,
    SelectivityCache & expression_selectivity,
    const VectorWithMemoryTracking<JoinActionRef *> & edges,
    const BitSet & left,
    const BitSet & right)
{
    SelectivityEstimate estimate;
    const auto & equivalences = query_graph.column_equivalences;
    using ConstClassPtr = EquivalenceClasses<JoinActionRef>::ConstClassPtr;
    auto side_of = [&](std::optional<UInt64> rel) -> const BitSet *
    {
        if (!rel)
            return nullptr;
        if (left.test(*rel))
            return &left;
        if (right.test(*rel))
            return &right;
        return nullptr;
    };
    auto resolve_side = [&](const JoinActionRef & ref, const ConstClassPtr & cls, const BitSet & side) -> ColumnDistinctValues
    {
        if (cls)
            if (auto narrowed = classSideDistinctValues(query_graph, dp_table, *cls, side))
                return *narrowed;
        return getColumnStats(query_graph, dp_table, ref.getSourceRelations(), ref.getColumnName());
    };

    for (const auto * edge : edges)
    {
        auto [op, lhs, rhs] = edge->asBinaryPredicate();
        if (op == JoinConditionOperator::Equals || op == JoinConditionOperator::NullSafeEquals)
        {
            const BitSet * lhs_side = side_of(lhs.getSourceRelations().getSingleBit());
            const BitSet * rhs_side = side_of(rhs.getSourceRelations().getSingleBit());
            if (lhs_side && rhs_side && lhs_side != rhs_side)
            {
                auto lhs_class = equivalences.getClass(lhs.resolveAliases());
                auto rhs_class = equivalences.getClass(rhs.resolveAliases());
                if (lhs_class && lhs_class == rhs_class)
                    continue;
                if (lhs_class || rhs_class)
                {
                    applyEquiKeyDistinctValues(
                        estimate, resolve_side(lhs, lhs_class, *lhs_side), resolve_side(rhs, rhs_class, *rhs_side));
                    continue;
                }
            }
        }
        mergeSelectivity(estimate, DB::computeSelectivity(query_graph, dp_table, expression_selectivity, *edge));
    }

    /// Also account for transitively-equivalent columns spanning both sides.
    UnorderedSetWithMemoryTracking<ConstClassPtr> visited;

    for (const auto & [member, equiv_class] : equivalences.getMembersInOrder())
    {
        auto member_rel = member.getSourceRelations().getSingleBit();
        if (!member_rel || !left.test(*member_rel))
            continue;

        if (!equiv_class || !visited.insert(equiv_class).second)
            continue;

        auto left_ndv = classSideDistinctValues(query_graph, dp_table, *equiv_class, left);
        auto right_ndv = classSideDistinctValues(query_graph, dp_table, *equiv_class, right);
        if (left_ndv && right_ndv)
            applyEquiKeyDistinctValues(estimate, *left_ndv, *right_ndv);
    }

    return estimate;
}

}
