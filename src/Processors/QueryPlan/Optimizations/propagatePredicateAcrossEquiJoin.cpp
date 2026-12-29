#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <Core/Settings.h>
#include <Functions/FunctionsComparison.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>

#include <optional>
#include <string>

namespace DB
{
namespace Setting
{
    extern const SettingsBool optimize_and_compare_chain;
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

/// kinds of conditions on a column, a bit mask
enum ConditionKind : UInt8
{
    UpperBound = 1,
    LowerBound = 2,
    OtherCondition = 4,
    AnyCondition = 7,
};

/// the kind of a condition for its argument that is the column
UInt8 getConditionKind(const ActionsDAG::Node & condition, size_t column_argument)
{
    const auto & name = condition.function_base->getName();
    if (name == "equals")
        return UpperBound | LowerBound;
    if (name == "less" || name == "lessOrEquals")
        return column_argument == 0 ? UpperBound : LowerBound;
    if (name == "greater" || name == "greaterOrEquals")
        return column_argument == 0 ? LowerBound : UpperBound;
    return OtherCondition;
}

struct Link
{
    ColumnWithTypeAndName column;
    /// conditions on the source column that hold for this column too
    UInt8 kinds = AnyCondition;
};

using Links = UnorderedMapWithMemoryTracking<std::string, Link>;

struct KeyPair
{
    JoinActionRef left;
    JoinActionRef right;
    /// conditions on the left key that hold for the right key, and the reverse
    UInt8 left_to_right = AnyCondition;
    UInt8 right_to_left = AnyCondition;
};

/// Key pairs, left first. Differing types are skipped: the JOIN casts them itself.
/// An inequality passes only the bounds of its direction: for l < r an upper bound of r bounds l
VectorWithMemoryTracking<KeyPair> getJoinKeyPairs(const JoinOperator & join_operator)
{
    VectorWithMemoryTracking<KeyPair> pairs;
    for (const auto & predicate : join_operator.expression)
    {
        auto [predicate_op, lhs, rhs] = predicate.asBinaryPredicate();
        UInt8 forward = AnyCondition;
        if (predicate_op == JoinConditionOperator::Less || predicate_op == JoinConditionOperator::LessOrEquals)
            forward = LowerBound;
        else if (predicate_op == JoinConditionOperator::Greater || predicate_op == JoinConditionOperator::GreaterOrEquals)
            forward = UpperBound;
        else if (predicate_op != JoinConditionOperator::Equals && predicate_op != JoinConditionOperator::NullSafeEquals)
            continue;

        UInt8 backward = forward == AnyCondition ? forward : forward ^ (UpperBound | LowerBound);
        if (forward != AnyCondition)
        {
            /// a residual condition runs after ANY picks a row, and the bounds need one order for both comparisons
            if (join_operator.strictness != JoinStrictness::All || !predicate.getNode()->function_base->getComparisonOrderDomain().isValid())
                continue;
        }

        if (lhs.fromRight() && rhs.fromLeft())
        {
            std::swap(lhs, rhs);
            std::swap(forward, backward);
        }
        else if (!lhs.fromLeft() || !rhs.fromRight())
            continue;

        if (!lhs.getColumn().type->equals(*rhs.getColumn().type))
            continue;
        pairs.emplace_back(lhs, rhs, forward, backward);
    }
    return pairs;
}

/// Keep in sync with what `optimizePrimaryKeyConditionAndLimit` walks up through, or the copy never prunes
bool isTransparentForPropagation(const IQueryPlanStep * step)
{
    if (const auto * expr = typeid_cast<const ExpressionStep *>(step))
        return !expr->getExpression().hasArrayJoin();
    return typeid_cast<const FilterStep *>(step) != nullptr;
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

/// The read of such a side derives the bounds of comparison chains for its index analysis
bool readDerivesChainBounds(const QueryPlan::Node * root)
{
    const auto * read = walkDown(root, [](const auto * n)
    {
        return typeid_cast<const ReadFromMergeTree *>(n->step.get()) != nullptr;
    });
    if (!read)
        return false;
    const auto & merge_tree = typeid_cast<const ReadFromMergeTree &>(*read->step);
    return !merge_tree.isQueryWithFinal() && merge_tree.getContext()->getSettingsRef()[Setting::optimize_and_compare_chain];
}

using PrunableColumns = UnorderedMapWithMemoryTracking<std::string, UInt8>;

/// A bound on a column that the target filter compares with a key column bounds the key: the read derives it
void addColumnsComparedWithKeys(const QueryPlan::Node * target_root, PrunableColumns & columns)
{
    const auto * filter_node = walkDown(target_root, [](const auto * n)
    {
        return typeid_cast<const FilterStep *>(n->step.get()) != nullptr;
    });
    if (!filter_node)
        return;

    const auto & filter = typeid_cast<const FilterStep &>(*filter_node->step);
    const auto * filter_root = filter.getExpression().tryFindInOutputs(filter.getFilterColumnName());
    if (!filter_root)
        return;

    PrunableColumns compared;
    for (const auto * atom : ActionsDAG::extractConjunctionAtoms(filter_root))
    {
        if (atom->type != ActionsDAG::ActionType::FUNCTION || atom->children.size() != 2
            || !atom->function_base->getComparisonOrderDomain().isValid()
            || !std::ranges::all_of(atom->children, [](const auto * child) { return child->type == ActionsDAG::ActionType::INPUT; }))
            continue;

        for (size_t key_argument = 0; key_argument < 2; ++key_argument)
        {
            const auto key = resolveDown(filter_node->children.front(), atom->children[key_argument]->result_name, /*stop_at_filter=*/false);
            const auto other = resolveDown(filter_node->children.front(), atom->children[1 - key_argument]->result_name, /*stop_at_filter=*/false);
            if (key && other && columns.contains(*key))
                compared[*other] |= getConditionKind(*atom, key_argument);
        }
    }
    for (const auto & [name, kinds] : compared)
        columns[name] |= kinds;
}

/// Columns the target's read can prune by, with the kinds of conditions that prune:
/// a MergeTree primary key, or join keys the source skips data by
PrunableColumns getTargetPrunableColumns(const QueryPlan::Node * target_root, const Links & substitution)
{
    const auto * read = walkDown(target_root, [](const auto * n)
    {
        return dynamic_cast<const SourceStepWithFilterBase *>(n->step.get()) != nullptr;
    });
    if (!read)
        return {};

    if (const auto * merge_tree = typeid_cast<const ReadFromMergeTree *>(read->step.get()))
    {
        /// Without `use_primary_key` the copy would just be a full scan filter
        if (!merge_tree->getContext()->getSettingsRef()[Setting::use_primary_key])
            return {};
        PrunableColumns result;
        for (const auto & name : merge_tree->getStorageMetadata()->getPrimaryKey().column_names)
            result[name] = AnyCondition;
        if (readDerivesChainBounds(target_root))
            addColumnsComparedWithKeys(target_root, result);
        return result;
    }

    const auto & source = dynamic_cast<const SourceStepWithFilterBase &>(*read->step);
    const auto & header = *source.getOutputHeader();
    PrunableColumns result;
    for (const auto & [_, link] : substitution)
    {
        const auto name = resolveDown(target_root, link.column.name, /*stop_at_filter=*/false);
        if (!name || result.contains(*name))
            continue;
        if (const auto * column = header.findByName(*name); column && source.canSkipDataByFilterOn(*column))
            result[*name] = AnyCondition;
    }
    return result;
}

/// Worth copying only when every substituted key is a prunable column of the target
bool atomCanPruneTarget(
    const QueryPlan::Node * target_root,
    const PrunableColumns & prunable_columns,
    const ActionsDAG::Node * atom,
    const Links & substitution)
{
    for (size_t i = 0; i < atom->children.size(); ++i)
    {
        const auto * child = atom->children[i];
        if (child->type != ActionsDAG::ActionType::INPUT)
            continue;
        const auto it = substitution.find(child->result_name);
        if (it == substitution.end())
            return false;
        const auto target_column = resolveDown(target_root, it->second.column.name, /*stop_at_filter=*/false);
        if (!target_column)
            return false;
        const auto prunable = prunable_columns.find(*target_column);
        if (prunable == prunable_columns.end() || !(prunable->second & getConditionKind(*atom, i)))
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
bool atomSafelySubstitutable(const ActionsDAG::Node * node, const Links & sub)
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
    for (size_t i = 0; i < node->children.size(); ++i)
    {
        const auto * child = node->children[i];
        if (child->type == ActionsDAG::ActionType::INPUT)
        {
            const auto it = sub.find(child->result_name);
            if (it == sub.end())
                return false;
            /// Substituting a column of another type would change the atom, and `FunctionIn`
            /// rejects a left argument that does not match the type the set was built with
            if (!it->second.column.type->equals(*child->result_type))
                return false;
            /// across an inequality only a bound of its direction holds, in the order of that inequality
            const auto kind = getConditionKind(*node, i);
            if ((it->second.kinds & kind) != kind)
                return false;
            if (it->second.kinds != AnyCondition && !node->function_base->getComparisonOrderDomain().isValid())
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
    const Links & substitution,
    QueryPlan::Nodes & nodes)
{
    auto * target_root = join_node->children[target_idx];
    if (!source_filter)
        return 0;
    const auto prunable_columns = getTargetPrunableColumns(target_root, substitution);
    if (prunable_columns.empty())
        return 0;

    Links filter_level_sub;
    UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> filter_level_columns;
    for (const auto & [join_name, link] : substitution)
    {
        if (auto filter_name = resolveDown(source_root, join_name, /*stop_at_filter=*/true))
        {
            filter_level_sub[*filter_name] = link;
            filter_level_columns[*filter_name] = link.column;
        }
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

    auto propagated_dag = ActionsDAG::buildFilterActionsDAG(propagatable, filter_level_columns, /*single_output_condition_node=*/true);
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

}

size_t tryPropagatePredicateAcrossEquiJoin(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings &)
{
    auto * join = typeid_cast<JoinStepLogical *>(parent_node->step.get());
    if (!join || parent_node->children.size() != 2)
        return 0;

    const auto & op = join->getJoinOperator();
    /// The copied atom is a function of the key alone, so it takes whole key groups: it cannot
    /// change which row `Any` picks, nor whether `Semi` finds a match. `any_join_distinct_right_table_keys`
    /// rewrites `ANY` into `Semi` / `RightAny`, so those shapes arrive here as well
    if (op.strictness != JoinStrictness::All && op.strictness != JoinStrictness::Any
        && op.strictness != JoinStrictness::Semi && op.strictness != JoinStrictness::RightAny)
        return 0;
    if (op.kind == JoinKind::Full || op.kind == JoinKind::Paste)
        return 0;

    /// Only this join's keys: pushdown has already sunk any usable filter below a nested join
    auto key_pairs = getJoinKeyPairs(op);
    if (key_pairs.empty())
        return 0;

    /// Both the source and the target filters are below the join, so `join_use_nulls`, which changes only the join output, does not matter
    Links l_to_r;
    Links r_to_l;
    /// The substituted column must be in the child's header; for `ON l.k = r.k + 1` it is not
    const auto & left_header  = *parent_node->children[0]->step->getOutputHeader();
    const auto & right_header = *parent_node->children[1]->step->getOutputHeader();
    const bool chains_to_left = readDerivesChainBounds(parent_node->children[0]);
    const bool chains_to_right = readDerivesChainBounds(parent_node->children[1]);
    for (const auto & [lhs, rhs, left_to_right, right_to_left] : key_pairs)
    {
        /// an equality passes more than an inequality of the same key, keep it
        const bool is_equality = left_to_right == AnyCondition;
        if (right_header.has(rhs.getColumn().name) && (is_equality || (chains_to_right && !l_to_r.contains(lhs.getColumnName()))))
            l_to_r[lhs.getColumnName()] = {rhs.getColumn(), left_to_right};
        if (left_header.has(lhs.getColumn().name) && (is_equality || (chains_to_left && !r_to_l.contains(rhs.getColumnName()))))
            r_to_l[rhs.getColumnName()] = {lhs.getColumn(), right_to_left};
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
