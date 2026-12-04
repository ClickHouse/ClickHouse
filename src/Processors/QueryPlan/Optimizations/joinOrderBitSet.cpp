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

    /// The rows of the input that has all of `relations`, if one of the two has.
    auto input_rows = [&](const BitSet & relations) -> std::optional<UInt64>
    {
        if (!relations.count())
            return {};
        if (isSubsetOf(relations, left))
            return left_entry->estimated_rows;
        if (isSubsetOf(relations, right))
            return right_entry->estimated_rows;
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
        const auto lhs = distinctValuesInJoinInput(keys.lhs, input_rows(keys.lhs_relations));
        const auto rhs = distinctValuesInJoinInput(keys.rhs, input_rows(keys.rhs_relations));
        applyEquiKeyDistinctValues(
            estimate, std::max(lhs.ndv.value_or(0), rhs.ndv.value_or(0)), std::max(lhs.upper_bound, rhs.upper_bound));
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

        /// Find the maximum NDV across all members of this class that belong
        /// to either side of the join. This is equivalent to evaluating all
        /// (left_member, right_member) pairs and taking the minimum selectivity,
        /// since min(1/max(l,r)) = 1/max(all l's and r's).
        UInt64 max_ndv = 0;
        UInt64 max_ndv_upper_bound = 0;
        bool has_left = false;
        bool has_right = false;
        for (const auto & equiv_member : *equiv_class)
        {
            auto relation = equiv_member.getSourceRelations().getSingleBit();
            if (!relation)
                continue;
            std::optional<UInt64> rows;
            if (left.test(*relation))
            {
                has_left = true;
                rows = left_entry->estimated_rows;
            }
            else if (right.test(*relation))
            {
                has_right = true;
                rows = right_entry->estimated_rows;
            }
            else
                continue;
            auto ndv = distinctValuesInJoinInput(
                getColumnStats(query_graph, dp_table, equiv_member.getSourceRelations(), equiv_member.getColumnName()), rows);
            max_ndv = std::max(max_ndv, ndv.ndv.value_or(0));
            max_ndv_upper_bound = std::max(max_ndv_upper_bound, ndv.upper_bound);
        }
        if (has_left && has_right)
            applyEquiKeyDistinctValues(estimate, max_ndv, max_ndv_upper_bound);
    }

    return estimate;
}

}
