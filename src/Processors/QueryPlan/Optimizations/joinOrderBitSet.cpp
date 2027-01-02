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

ColumnDistinctValues classSideDistinctValues(
    const QueryGraph & query_graph,
    const PlanMemo & dp_table,
    const EquivalenceClasses<JoinActionRef>::Class & equiv_class,
    const BitSet & side,
    bool & present)
{
    UnorderedMapWithMemoryTracking<UInt64, ColumnDistinctValues> per_relation;
    for (const auto & member : equiv_class)
    {
        auto rel = member.getSourceRelations().getSingleBit();
        if (!rel || !side.test(*rel))
            continue;
        auto stats = getColumnStats(query_graph, dp_table, member.getSourceRelations(), member.getColumnName());
        auto & dst = per_relation[*rel];
        if (stats.ndv)
            dst.ndv = std::max(dst.ndv.value_or(0), *stats.ndv);
        dst.upper_bound = std::max(dst.upper_bound, stats.upper_bound);
    }
    present = !per_relation.empty();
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
    const auto & equivalences = query_graph.column_equivalences;
    if (equivalences.getMembersInOrder().empty())
        return DB::computeSelectivity(query_graph, dp_table, expression_selectivity, edges);

    SelectivityEstimate estimate;
    auto resolve = [&](const JoinActionRef & ref, const BitSet & side)
    {
        if (auto cls = equivalences.getClass(ref.resolveAliases()))
        {
            bool present = false;
            auto narrowed = classSideDistinctValues(query_graph, dp_table, *cls, side, present);
            if (present)
                return narrowed;
        }
        return getColumnStats(query_graph, dp_table, ref.getSourceRelations(), ref.getColumnName());
    };

    for (const auto * edge : edges)
    {
        auto [op, lhs, rhs] = edge->asBinaryPredicate();
        auto lhs_rel = lhs.getSourceRelations().getSingleBit();
        auto rhs_rel = rhs.getSourceRelations().getSingleBit();
        if ((op == JoinConditionOperator::Equals || op == JoinConditionOperator::NullSafeEquals) && lhs_rel && rhs_rel)
        {
            const bool lhs_left = left.test(*lhs_rel);
            const bool rhs_left = left.test(*rhs_rel);
            if (lhs_left != rhs_left && (lhs_left ? right.test(*rhs_rel) : right.test(*lhs_rel)))
            {
                applyEquiKeyDistinctValues(estimate, resolve(lhs, lhs_left ? left : right), resolve(rhs, rhs_left ? left : right));
                continue;
            }
        }
        mergeSelectivity(estimate, DB::computeSelectivity(query_graph, dp_table, expression_selectivity, *edge));
    }

    /// Also account for transitively-equivalent columns spanning both sides.
    using ConstClassPtr = EquivalenceClasses<JoinActionRef>::ConstClassPtr;
    UnorderedSetWithMemoryTracking<ConstClassPtr> visited;

    for (const auto & [member, equiv_class] : query_graph.column_equivalences.getMembersInOrder())
    {
        auto member_rel = member.getSourceRelations().getSingleBit();
        if (!member_rel || !left.test(*member_rel))
            continue;

        if (!equiv_class || !visited.insert(equiv_class).second)
            continue;

        bool has_left = false;
        bool has_right = false;
        auto left_ndv = classSideDistinctValues(query_graph, dp_table, *equiv_class, left, has_left);
        auto right_ndv = classSideDistinctValues(query_graph, dp_table, *equiv_class, right, has_right);
        if (has_left && has_right)
            applyEquiKeyDistinctValues(estimate, left_ndv, right_ndv);
    }

    return estimate;
}

}
