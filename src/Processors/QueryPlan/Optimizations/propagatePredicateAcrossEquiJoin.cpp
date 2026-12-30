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

/// what a condition says about a column, a bit mask
enum ConditionKind : UInt8
{
    UpperBound = 1,
    LowerBound = 2,
    AnyBound = UpperBound | LowerBound,
    OtherCondition = 4,
    AnyCondition = AnyBound | OtherCondition,
};

/// a bound needs a comparison with a valid order
UInt8 getConditionKind(const ActionsDAG::Node & condition, const ActionsDAG::Node * column)
{
    if (condition.children.size() != 2 || !condition.function_base->getComparisonOrderDomain().isValid())
        return OtherCondition;

    const auto & name = condition.function_base->getName();
    const bool is_left = column == condition.children.front();
    if (name == "equals")
        return AnyBound;
    if (name == "less" || name == "lessOrEquals")
        return is_left ? UpperBound : LowerBound;
    if (name == "greater" || name == "greaterOrEquals")
        return is_left ? LowerBound : UpperBound;
    return OtherCondition;
}

struct Link
{
    ColumnWithTypeAndName column;
    /// conditions on the source column that hold for this one
    UInt8 kinds = AnyCondition;
};

using SubstitutionMap = UnorderedMapWithMemoryTracking<std::string, Link>;

struct KeyPair
{
    JoinActionRef left;
    JoinActionRef right;
    UInt8 left_to_right = AnyCondition;
    UInt8 right_to_left = AnyCondition;
};

/// Key pairs, left first. Differing types are skipped: the JOIN casts them itself
VectorWithMemoryTracking<KeyPair> getJoinKeyPairs(const JoinOperator & join_operator)
{
    VectorWithMemoryTracking<KeyPair> pairs;
    for (const auto & predicate : join_operator.expression)
    {
        auto [predicate_op, lhs, rhs] = predicate.asBinaryPredicate();
        /// for lhs < rhs a lower bound of lhs bounds rhs, and an upper bound of rhs bounds lhs
        UInt8 lhs_to_rhs = AnyCondition;
        UInt8 rhs_to_lhs = AnyCondition;
        if (predicate_op == JoinConditionOperator::Less || predicate_op == JoinConditionOperator::LessOrEquals)
        {
            lhs_to_rhs = LowerBound;
            rhs_to_lhs = UpperBound;
        }
        else if (predicate_op == JoinConditionOperator::Greater || predicate_op == JoinConditionOperator::GreaterOrEquals)
        {
            lhs_to_rhs = UpperBound;
            rhs_to_lhs = LowerBound;
        }
        else if (predicate_op != JoinConditionOperator::Equals && predicate_op != JoinConditionOperator::NullSafeEquals)
            continue;

        /// a residual condition runs after ANY picks a row
        if (lhs_to_rhs != AnyCondition
            && (join_operator.strictness != JoinStrictness::All || !predicate.getNode()->function_base->getComparisonOrderDomain().isValid()))
            continue;

        if (lhs.fromRight() && rhs.fromLeft())
        {
            std::swap(lhs, rhs);
            std::swap(lhs_to_rhs, rhs_to_lhs);
        }
        else if (!lhs.fromLeft() || !rhs.fromRight())
            continue;

        if (!lhs.getColumn().type->equals(*rhs.getColumn().type))
            continue;
        pairs.emplace_back(lhs, rhs, lhs_to_rhs, rhs_to_lhs);
    }
    return pairs;
}

/// one link for a source column: an equality passes more than an inequality, else the first one stays
void addLink(SubstitutionMap & links, const std::string & source, Link link)
{
    if (link.kinds == AnyCondition)
        links[source] = std::move(link);
    else
        links.try_emplace(source, std::move(link));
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

/// Columns the target's read can prune by: a MergeTree primary key, or join keys the source skips data by
NameSet getTargetPrunableColumns(const QueryPlan::Node * target_root, const SubstitutionMap & substitution)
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
        const auto & primary_key = merge_tree->getStorageMetadata()->getPrimaryKey();
        return NameSet(primary_key.column_names.begin(), primary_key.column_names.end());
    }

    const auto & source = dynamic_cast<const SourceStepWithFilterBase &>(*read->step);
    const auto & header = *source.getOutputHeader();
    NameSet result;
    for (const auto & [_, link] : substitution)
    {
        const auto name = resolveDown(target_root, link.column.name, /*stop_at_filter=*/false);
        if (!name || result.contains(*name))
            continue;
        if (const auto * column = header.findByName(*name); column && source.canSkipDataByFilterOn(*column))
            result.insert(*name);
    }
    return result;
}

/// such a read derives the bounds of comparison chains for its index analysis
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

using ComparedColumns = UnorderedMapWithMemoryTracking<std::string, UInt8>;

/// columns that the target filter compares with a prunable one
ComparedColumns getColumnsComparedWithPrunable(const QueryPlan::Node * target_root, const NameSet & prunable_columns)
{
    ComparedColumns result;
    const auto * filter_node = walkDown(target_root, [](const auto * n)
    {
        return typeid_cast<const FilterStep *>(n->step.get()) != nullptr;
    });
    if (!filter_node)
        return result;

    const auto & filter = typeid_cast<const FilterStep &>(*filter_node->step);
    const auto * filter_root = filter.getExpression().tryFindInOutputs(filter.getFilterColumnName());
    if (!filter_root)
        return result;

    const auto resolve = [&](const ActionsDAG::Node * node) -> std::optional<std::string>
    {
        if (node->type != ActionsDAG::ActionType::INPUT)
            return {};
        return resolveDown(filter_node->children.front(), node->result_name, /*stop_at_filter=*/false);
    };

    for (const auto * atom : ActionsDAG::extractConjunctionAtoms(filter_root))
    {
        if (atom->type != ActionsDAG::ActionType::FUNCTION || atom->children.size() != 2)
            continue;

        const auto left = resolve(atom->children[0]);
        const auto right = resolve(atom->children[1]);
        if (!left || !right)
            continue;
        /// for key < b an upper bound of b bounds the key
        if (prunable_columns.contains(*left))
            result[*right] |= getConditionKind(*atom, atom->children[0]) & AnyBound;
        if (prunable_columns.contains(*right))
            result[*left] |= getConditionKind(*atom, atom->children[1]) & AnyBound;
    }
    return result;
}

/// Worth copying only when every substituted key is a prunable column of the target
bool atomCanPruneTarget(
    const QueryPlan::Node * target_root,
    const NameSet & prunable_columns,
    const ComparedColumns & compared_columns,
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
        const auto target_column = resolveDown(target_root, it->second.column.name, /*stop_at_filter=*/false);
        if (!target_column)
            return false;
        if (prunable_columns.contains(*target_column))
            continue;
        const auto compared = compared_columns.find(*target_column);
        if (compared == compared_columns.end() || !(compared->second & getConditionKind(*atom, child)))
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
            if (!it->second.column.type->equals(*child->result_type))
                return false;
            /// across an inequality only a bound of its direction holds
            if (const auto kind = getConditionKind(*node, child); (it->second.kinds & kind) != kind)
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
    const auto prunable_columns = getTargetPrunableColumns(target_root, substitution);
    if (prunable_columns.empty())
        return 0;
    /// only such a read uses a bound across an inequality or on a compared column
    const bool derives_chain_bounds = readDerivesChainBounds(target_root);
    const auto compared_columns = derives_chain_bounds ? getColumnsComparedWithPrunable(target_root, prunable_columns) : ComparedColumns{};

    SubstitutionMap filter_level_sub;
    UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> filter_level_columns;
    for (const auto & [join_name, link] : substitution)
    {
        if (link.kinds != AnyCondition && !derives_chain_bounds)
            continue;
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
            && atomCanPruneTarget(target_root, prunable_columns, compared_columns, atom, filter_level_sub))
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
    SubstitutionMap l_to_r;
    SubstitutionMap r_to_l;
    /// The substituted column must be in the child's header; for `ON l.k = r.k + 1` it is not
    const auto & left_header  = *parent_node->children[0]->step->getOutputHeader();
    const auto & right_header = *parent_node->children[1]->step->getOutputHeader();
    for (const auto & [lhs, rhs, left_to_right, right_to_left] : key_pairs)
    {
        if (right_header.has(rhs.getColumn().name))
            addLink(l_to_r, lhs.getColumnName(), {rhs.getColumn(), left_to_right});
        if (left_header.has(lhs.getColumn().name))
            addLink(r_to_l, rhs.getColumnName(), {lhs.getColumn(), right_to_left});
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
