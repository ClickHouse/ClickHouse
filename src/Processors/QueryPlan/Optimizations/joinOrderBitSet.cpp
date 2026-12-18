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

/// Compute selectivity combining direct edges and transitive equivalence classes.
/// Direct edges and transitive equivalences may cover different columns between
/// the two relation sets, so both contribute to the overall selectivity.
SelectivityEstimate computeSelectivity(
    const QueryGraph & query_graph,
    const PlanMemo & dp_table,
    SelectivityCache & expression_selectivity,
    const VectorWithMemoryTracking<JoinActionRef *> & edges,
    const DPJoinEntryPtr & left_entry,
    const DPJoinEntryPtr & right_entry)
{
    const BitSet & left = left_entry->relations;
    const BitSet & right = right_entry->relations;

    const std::array<std::optional<UInt64>, 2> input_rows{left_entry->estimated_rows, right_entry->estimated_rows};

    /// The side of the join that has all of `relations`: 0 for the left input, 1 for the right one.
    auto side_of = [&](const BitSet & relations) -> std::optional<size_t>
    {
        if (!relations.count())
            return {};
        if (isSubsetOf(relations, left))
            return 0;
        if (isSubsetOf(relations, right))
            return 1;
        return {};
    };

    SelectivityEstimate estimate;
    for (const auto * edge : edges)
    {
        auto [it, inserted] = expression_selectivity.try_emplace(*edge);
        if (inserted)
            it->second = getEquiConditionKeys(query_graph, dp_table, *edge);
        const auto & keys = it->second;
        if (!keys.is_equality)
            continue;

        const auto lhs_side = side_of(keys.lhs_relations);
        const auto rhs_side = side_of(keys.rhs_relations);
        if (!lhs_side || !rhs_side || *lhs_side == *rhs_side)
        {
            applyEquiKeyDistinctValues(
                estimate,
                std::max(keys.lhs.ndv.value_or(0), keys.rhs.ndv.value_or(0)),
                std::max(keys.lhs.upper_bound, keys.rhs.upper_bound));
            continue;
        }
        applyEquiKeyColumns(estimate, input_rows, [&](auto && add)
        {
            add(*lhs_side, keys.lhs);
            add(*rhs_side, keys.rhs);
        });
    }

    /// Also account for transitively-equivalent columns spanning both sides.
    using ConstClassPtr = EquivalenceClasses<JoinActionRef>::ConstClassPtr;
    UnorderedSetWithMemoryTracking<ConstClassPtr> visited;

    for (const auto & [member, _] : query_graph.column_equivalences.getMemberToClassMap())
    {
        auto member_rel = member.getSourceRelations().getSingleBit();
        if (!member_rel || !left.test(*member_rel))
            continue;

        auto equiv_class = query_graph.column_equivalences.getClass(member);
        if (!equiv_class || !visited.insert(equiv_class).second)
            continue;

        /// The largest distinct count of all columns of the class on both sides gives the smallest selectivity
        /// of all pairs of a column of the left input and a column of the right input.
        applyEquiKeyColumns(estimate, input_rows, [&](auto && add)
        {
            for (const auto & equiv_member : *equiv_class)
            {
                auto relation = equiv_member.getSourceRelations().getSingleBit();
                if (!relation)
                    continue;
                if (left.test(*relation))
                    add(0, getKeyColumnStats(query_graph, dp_table, equiv_member));
                else if (right.test(*relation))
                    add(1, getKeyColumnStats(query_graph, dp_table, equiv_member));
            }
        });
    }

    return estimate;
}

}
