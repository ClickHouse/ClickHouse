#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <Core/Settings.h>
#include <DataTypes/hasNullable.h>
#include <Functions/FunctionsComparison.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/optimizePrewhere.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>

#include <optional>
#include <string>

namespace DB
{
namespace Setting
{
    extern const SettingsBool use_primary_key;
}
}

namespace DB::QueryPlanOptimizations
{

/// Copies filter conjuncts across equi-join keys so the other side can prune its primary key or skip data by statistics.
/// Limited to `Expression`/`Filter` chains, see `isTransparentForPropagation`

/// Defined in partialJoinFilterPushDown.cpp
void addFilterOnTop(QueryPlan::Node & join_node, size_t child_idx, QueryPlan::Nodes & nodes, ActionsDAG filter_dag);

namespace
{

using SubstitutionMap = UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName>;

/// Equi-key pairs, left first. Differing types are skipped: the JOIN casts them itself
VectorWithMemoryTracking<std::pair<JoinActionRef, JoinActionRef>> getEquiJoinKeyPairs(const JoinOperator & join_operator)
{
    VectorWithMemoryTracking<std::pair<JoinActionRef, JoinActionRef>> pairs;
    for (const auto & predicate : join_operator.expression)
    {
        auto [predicate_op, lhs, rhs] = predicate.asBinaryPredicate();
        if (predicate_op != JoinConditionOperator::Equals && predicate_op != JoinConditionOperator::NullSafeEquals)
            continue;

        if (lhs.fromRight() && rhs.fromLeft())
            std::swap(lhs, rhs);
        else if (!lhs.fromLeft() || !rhs.fromRight())
            continue;

        if (!lhs.getColumn().type->equals(*rhs.getColumn().type))
            continue;
        pairs.emplace_back(lhs, rhs);
    }
    return pairs;
}

/// The copy prunes the read below the expression, so its functions run on fewer rows and on other blocks
bool dependsOnReadRows(const ActionsDAG & dag)
{
    return isSensitiveToEvaluationCount(dag) || dag.hasBlockDependentFunctions();
}

/// Keep in sync with what `optimizePrimaryKeyConditionAndLimit` walks up through, or the copy never prunes
bool isTransparentForPropagation(const IQueryPlanStep * step)
{
    if (const auto * expr = typeid_cast<const ExpressionStep *>(step))
        return !expr->getExpression().hasArrayJoin() && !dependsOnReadRows(expr->getExpression());
    if (const auto * filter = typeid_cast<const FilterStep *>(step))
        return !dependsOnReadRows(filter->getExpression());
    return false;
}

/// Walk down transparent steps until `predicate` matches or the chain ends
template <typename Predicate>
const QueryPlan::Node * walkDown(const QueryPlan::Node * node, Predicate && predicate)
{
    while (node)
    {
        if (predicate(node))
            return node;
        if (!isTransparentForPropagation(node->step.get()) || node->children.size() != 1)
            return nullptr;
        node = node->children.front();
    }
    return nullptr;
}

std::optional<std::string> resolveDown(const QueryPlan::Node * node, std::string name, bool stop_at_filter);

const FilterStep * findFilterBelow(const QueryPlan::Node * node)
{
    const auto * found = walkDown(node, [](const auto * n)
    {
        return typeid_cast<const FilterStep *>(n->step.get()) != nullptr;
    });
    return found ? typeid_cast<const FilterStep *>(found->step.get()) : nullptr;
}

/// Columns the target's read can prune by: a MergeTree primary key, or join keys the source skips data by
NameSet getTargetPrunableColumns(const QueryPlan::Node * target_root, const SubstitutionMap & substitution)
{
    const auto * read = walkDown(target_root, [](const auto * n)
    {
        return dynamic_cast<const SourceStepWithFilterBase *>(n->step.get()) != nullptr;
    });
    if (!read)
        return {};

    const auto & source = dynamic_cast<const SourceStepWithFilterBase &>(*read->step);
    /// The read's own filters also run only on the rows the copy keeps
    if (const auto prewhere = source.getPrewhereInfo(); prewhere && dependsOnReadRows(prewhere->prewhere_actions))
        return {};
    if (const auto row_level_filter = source.getRowLevelFilter(); row_level_filter && dependsOnReadRows(row_level_filter->actions))
        return {};

    if (const auto * merge_tree = typeid_cast<const ReadFromMergeTree *>(read->step.get()))
    {
        /// Without `use_primary_key` the copy would just be a full scan filter
        if (!merge_tree->getContext()->getSettingsRef()[Setting::use_primary_key])
            return {};
        /// The reader would fill such a default, or apply a pending mutation or a masking policy, only on the rows the
        /// primary key keeps
        const auto mutations = merge_tree->getMutationsSnapshot();
        if (hasStatefulDefaultOfMissingColumns(
                *merge_tree, merge_tree->getParts(), merge_tree->requiredSourceColumns(), /*or_sensitive_to_evaluation_count=*/true)
            || (mutations && mutations->hasDataMutations())
            || merge_tree->getMergeTreeData().hasEnabledMaskingPolicies(merge_tree->getContext()))
            return {};
        /// An absolute `SAMPLE` size or offset becomes a fraction of the rows the primary key keeps
        const auto & query_info = merge_tree->getQueryInfo();
        const auto is_absolute = [](const auto & ratio) { return ratio && ratio->numerator > ratio->denominator; };
        if (is_absolute(query_info.getSampleSizeRatio()) || is_absolute(query_info.getSampleOffsetRatio()))
            return {};
        const auto & primary_key = merge_tree->getStorageMetadata()->getPrimaryKey();
        return NameSet(primary_key.column_names.begin(), primary_key.column_names.end());
    }

    const auto & header = *source.getOutputHeader();
    NameSet result;
    for (const auto & [_, target_column] : substitution)
    {
        const auto name = resolveDown(target_root, target_column.name, /*stop_at_filter=*/false);
        if (!name || result.contains(*name))
            continue;
        if (const auto * column = header.findByName(*name); column && source.canSkipDataByFilterOn(*column))
            result.insert(*name);
    }
    return result;
}

/// Worth copying only when every substituted key is a prunable column of the target
bool atomCanPruneTarget(
    const QueryPlan::Node * target_root,
    const NameSet & prunable_columns,
    const ActionsDAG::Node * atom,
    const SubstitutionMap & substitution)
{
    for (const auto * child : atom->children)
    {
        if (child->type != ActionsDAG::ActionType::INPUT)
            continue;
        const auto it = substitution.find(child->result_name);
        if (it == substitution.end())
            return false;
        const auto target_column = resolveDown(target_root, it->second.name, /*stop_at_filter=*/false);
        if (!target_column || !prunable_columns.contains(*target_column))
            return false;
    }
    return true;
}

/// result_names of atoms the target filter already has, for dedup
UnorderedSetWithMemoryTracking<std::string> collectTargetAtoms(const QueryPlan::Node * target_root)
{
    UnorderedSetWithMemoryTracking<std::string> result;
    const auto * target_filter = findFilterBelow(target_root);
    if (!target_filter)
        return result;
    const auto & dag = target_filter->getExpression();
    const auto * filter_root = dag.tryFindInOutputs(target_filter->getFilterColumnName());
    if (!filter_root)
        return result;
    for (const auto * atom : ActionsDAG::extractConjunctionAtoms(filter_root))
        result.insert(atom->result_name);
    return result;
}

/// Shapes `KeyCondition` can turn into a key atom. `IN` with a constant set gives ranges just like
/// a comparison does
bool atomSafelySubstitutable(const ActionsDAG::Node * node, const SubstitutionMap & sub)
{
    if (!node || node->type != ActionsDAG::ActionType::FUNCTION || !node->function_base)
        return false;

    const auto & name = node->function_base->getName();
    const bool is_set_check = name == "in";
    const bool is_comparison = name == "equals" || name == "notEquals"
        || name == "less" || name == "greater" || name == "lessOrEquals" || name == "greaterOrEquals";
    if ((!is_comparison && !is_set_check) || node->children.size() != 2)
        return false;

    /// The atom will also run on target rows the source never saw, so it must not throw on them:
    /// a comparison across type domains parses one side per row and can fail there
    if (is_comparison && comparisonCanThrow(node->children[0]->result_type, node->children[1]->result_type))
        return false;
    if (!node->function_base->isDeterministic())
        return false;

    size_t substituted_keys = 0;
    for (const auto * child : node->children)
    {
        if (child->type == ActionsDAG::ActionType::INPUT)
        {
            const auto it = sub.find(child->result_name);
            if (it == sub.end())
                return false;
            /// Substituting a column of another type would change the atom, and `FunctionIn`
            /// rejects a left argument that does not match the type the set was built with
            if (!it->second.type->equals(*child->result_type))
                return false;
            /// `IN` compares floats bitwise, while a sort-based join takes every NaN as one key
            if (is_set_check && hasTypeThatCanContainFloat(child->result_type))
                return false;
            ++substituted_keys;
        }
        else if (child->type != ActionsDAG::ActionType::COLUMN)
            return false;
    }
    /// `KeyCondition` only builds `key <op> const`, so `k1 = k2` would be a full scan filter
    return substituted_keys == 1;
}

/// Follow the ALIAS chain to the first INPUT. A computed name (`sipHash64(k) AS k`) resolves to nothing
std::optional<std::string> resolveInsideDAG(const ActionsDAG & dag, const std::string & name)
{
    const auto * node = dag.tryFindInOutputs(name);
    /// Not an output here, so this step does not rename it
    if (!node)
        return name;
    while (node->type == ActionsDAG::ActionType::ALIAS && !node->children.empty())
        node = node->children.front();
    if (node->type != ActionsDAG::ActionType::INPUT)
        return {};
    return node->result_name;
}

/// Undo renames, `__tableX.orderkey` -> `orderkey`. The source stops at its filter, the target goes to the read
std::optional<std::string> resolveDown(const QueryPlan::Node * node, std::string name, bool stop_at_filter)
{
    while (node)
    {
        const auto * filter = typeid_cast<const FilterStep *>(node->step.get());
        if (filter && stop_at_filter)
            return resolveInsideDAG(filter->getExpression(), name);
        if (!isTransparentForPropagation(node->step.get()) || node->children.size() != 1)
            return name;
        const auto * expr = typeid_cast<const ExpressionStep *>(node->step.get());
        if (filter || expr)
        {
            auto resolved = resolveInsideDAG(filter ? filter->getExpression() : expr->getExpression(), name);
            if (!resolved)
                return {};
            name = std::move(*resolved);
        }
        node = node->children.front();
    }
    return name;
}

size_t tryPropagateToSide(
    QueryPlan::Node * join_node,
    size_t target_idx,
    QueryPlan::Node * source_root,
    const FilterStep * source_filter,
    const SubstitutionMap & substitution,
    QueryPlan::Nodes & nodes)
{
    auto * target_root = join_node->children[target_idx];
    if (!source_filter)
        return 0;
    /// The join's own expressions also run on the rows the copy leaves
    if (dependsOnReadRows(typeid_cast<const JoinStepLogical &>(*join_node->step).getActionsDAG()))
        return 0;
    const auto prunable_columns = getTargetPrunableColumns(target_root, substitution);
    if (prunable_columns.empty())
        return 0;

    SubstitutionMap filter_level_sub;
    for (const auto & [join_name, target_col] : substitution)
    {
        /// A source filter above the join reads the join's own names
        auto filter_name = source_root ? resolveDown(source_root, join_name, /*stop_at_filter=*/true) : std::optional<std::string>(join_name);
        if (filter_name)
            filter_level_sub[*filter_name] = target_col;
    }

    const auto & src_dag = source_filter->getExpression();
    const auto * filter_root = src_dag.tryFindInOutputs(source_filter->getFilterColumnName());
    if (!filter_root)
        return 0;

    ActionsDAG::NodeRawConstPtrs propagatable;
    for (const auto * atom : ActionsDAG::extractConjunctionAtoms(filter_root))
    {
        if (atomSafelySubstitutable(atom, filter_level_sub)
            && atomCanPruneTarget(target_root, prunable_columns, atom, filter_level_sub))
            propagatable.push_back(atom);
    }
    if (propagatable.empty())
        return 0;

    auto propagated_dag = ActionsDAG::buildFilterActionsDAG(propagatable, filter_level_sub, /*single_output_condition_node=*/true);
    if (!propagated_dag)
        return 0;
    propagated_dag->deduplicateSubtrees();
    /// addFilterOnTop requires exactly one output (filter column)
    if (propagated_dag->getOutputs().size() != 1)
        return 0;

    /// Drop conjuncts the target already has: equal result_name means structurally equal atom
    auto existing_target_atoms = collectTargetAtoms(target_root);
    if (!existing_target_atoms.empty())
    {
        const auto * propagated_root = propagated_dag->getOutputs().front();
        ActionsDAG::NodeRawConstPtrs novel_atoms;
        for (const auto * atom : ActionsDAG::extractConjunctionAtoms(propagated_root))
        {
            if (!existing_target_atoms.contains(atom->result_name))
                novel_atoms.push_back(atom);
        }
        if (novel_atoms.empty())
            return 0;
        auto novel_dag = ActionsDAG::buildFilterActionsDAG(novel_atoms, /*node_name_to_input_node_column=*/{}, /*single_output_condition_node=*/true);
        if (!novel_dag || novel_dag->getOutputs().size() != 1)
            return 0;
        propagated_dag = std::move(novel_dag);
    }

    addFilterOnTop(*join_node, target_idx, nodes, std::move(*propagated_dag));
    join_node->children[target_idx]->step->setStepDescription("Propagated equi-join filter");
    return 1;
}

/// Every row of an INNER `ASOF` join has equal keys on both sides, so a copy of a key atom to either side only drops rows
/// this filter drops
size_t tryPropagateFromFilterAboveAsofJoin(QueryPlan::Node * filter_node, QueryPlan::Nodes & nodes)
{
    const auto * filter = typeid_cast<const FilterStep *>(filter_node->step.get());
    if (!filter || filter_node->children.size() != 1)
        return 0;
    /// The filter's other conjuncts then see fewer rows
    if (dependsOnReadRows(filter->getExpression()))
        return 0;
    auto * join_node = filter_node->children.front();
    const auto * join = typeid_cast<const JoinStepLogical *>(join_node->step.get());
    if (!join || join_node->children.size() != 2)
        return 0;
    const auto & op = join->getJoinOperator();
    if (op.strictness != JoinStrictness::Asof || op.kind != JoinKind::Inner)
        return 0;

    const auto & join_outputs = join->getActionsDAG().getOutputs();
    const auto & left_header = *join_node->children[0]->step->getOutputHeader();
    const auto & right_header = *join_node->children[1]->step->getOutputHeader();
    SubstitutionMap to_left;
    SubstitutionMap to_right;
    for (const auto & [lhs, rhs] : getEquiJoinKeyPairs(op))
    {
        /// The filter reads the join output, which is the right key itself only if the join passes the key through
        if (std::ranges::find(join_outputs, rhs.getNode()) == join_outputs.end())
            continue;
        if (left_header.has(lhs.getColumn().name))
            to_left[rhs.getColumnName()] = lhs.getColumn();
        if (right_header.has(rhs.getColumn().name))
            to_right[rhs.getColumnName()] = rhs.getColumn();
    }

    size_t propagated = 0;
    if (!to_left.empty())
        propagated += tryPropagateToSide(join_node, 0, /*source_root=*/nullptr, filter, to_left, nodes);
    if (!to_right.empty())
        propagated += tryPropagateToSide(join_node, 1, /*source_root=*/nullptr, filter, to_right, nodes);
    return propagated;
}

}

size_t tryPropagatePredicateAcrossEquiJoin(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &)
{
    if (typeid_cast<const FilterStep *>(parent_node->step.get()))
        return tryPropagateFromFilterAboveAsofJoin(parent_node, nodes);

    auto * join = typeid_cast<JoinStepLogical *>(parent_node->step.get());
    if (!join || parent_node->children.size() != 2)
        return 0;

    const auto & op = join->getJoinOperator();
    /// The copied atom is a function of the key alone, so it takes whole key groups: it cannot
    /// change which row `Any` picks, whether `Semi` finds a match, nor which row `Asof` finds closest.
    /// `any_join_distinct_right_table_keys` rewrites `ANY` into `Semi` / `RightAny`, so those shapes arrive here as well
    if (op.strictness != JoinStrictness::All && op.strictness != JoinStrictness::Any
        && op.strictness != JoinStrictness::Semi && op.strictness != JoinStrictness::RightAny
        && op.strictness != JoinStrictness::Asof)
        return 0;
    if (op.kind == JoinKind::Full || op.kind == JoinKind::Paste)
        return 0;

    /// Only this join's keys: pushdown has already sunk any usable filter below a nested join
    auto equi_pairs = getEquiJoinKeyPairs(op);
    if (equi_pairs.empty())
        return 0;

    /// Both the source and the target filters are below the join, so `join_use_nulls`, which changes only the join output, does not matter
    SubstitutionMap l_to_r;
    SubstitutionMap r_to_l;
    /// The substituted column must be in the child's header; for `ON l.k = r.k + 1` it is not
    const auto & left_header  = *parent_node->children[0]->step->getOutputHeader();
    const auto & right_header = *parent_node->children[1]->step->getOutputHeader();
    for (const auto & [lhs, rhs] : equi_pairs)
    {
        if (right_header.has(rhs.getColumn().name))
            l_to_r[lhs.getColumnName()] = rhs.getColumn();
        if (left_header.has(lhs.getColumn().name))
            r_to_l[rhs.getColumnName()] = lhs.getColumn();
    }

    /// LEFT keeps unmatched left rows, so only L->R is safe there; mirrored for RIGHT, both for INNER
    const bool can_l_to_r = (op.kind == JoinKind::Inner || op.kind == JoinKind::Left)  && !l_to_r.empty();
    const bool can_r_to_l = (op.kind == JoinKind::Inner || op.kind == JoinKind::Right) && !r_to_l.empty();

    /// Snapshot the sources before the first copy mutates the tree
    QueryPlan::Node * left_root = parent_node->children[0];
    QueryPlan::Node * right_root = parent_node->children[1];
    const FilterStep * left_filter  = findFilterBelow(left_root);
    const FilterStep * right_filter = findFilterBelow(right_root);

    size_t propagated = 0;
    if (can_l_to_r)
        propagated += tryPropagateToSide(parent_node, 1, left_root, left_filter, l_to_r, nodes);
    if (can_r_to_l)
        propagated += tryPropagateToSide(parent_node, 0, right_root, right_filter, r_to_l, nodes);
    return propagated;
}

}
