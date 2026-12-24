#include <Columns/ColumnConst.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/QueueWithMemoryTracking.h>
#include <Columns/IColumn.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <Common/assert_cast.h>

#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <Interpreters/Context.h>
#include <Interpreters/JoinExpressionActions.h>

#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/FunctionFactory.h>
#include <Functions/indexHint.h>

#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/CommonSubplanStep.h>
#include <Processors/QueryPlan/CreateSetAndFilterOnTheFlyStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/CubeStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/IntersectOrExceptStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/ReadFromLocalReplica.h>
#include <Processors/QueryPlan/ReadFromMemoryStorageStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/ReadFromSystemNumbersStep.h>
#include <Processors/QueryPlan/RollupStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/TotalsHavingStep.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/Transforms/ExpressionTransform.h>

#include <Storages/StorageLog.h>
#include <Storages/StorageMerge.h>

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ActionsDAGTraversal.h>
#include <Interpreters/ArrayJoinAction.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/TableJoin.h>
#include <fmt/format.h>
#include <algorithm>
#include <array>
#include <string_view>

#include <algorithm>
#include <concepts>
#include <iterator>
#include <ranges>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace DB::Setting
{
    extern const SettingsBool parallel_replicas_filter_pushdown;
}

namespace DB::QueryPlanOptimizations
{

/// The branch input column this DAG output carries through, renamed through alias nodes only, or null
/// if the output is a computed value rather than an input.
static const ActionsDAG::Node * resolvePassThroughInput(const ActionsDAG::Node * node)
{
    while (node && node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.empty() ? nullptr : node->children.front();
    return node && node->type == ActionsDAG::ActionType::INPUT ? node : nullptr;
}

/// Assert that `node->children` has at least `child_num` elements
static void checkChildrenSize(QueryPlan::Node * node, size_t child_num)
{
    auto & child = node->step;
    if (child_num > child->getInputHeaders().size() || child_num > node->children.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of children: expected at least {}, got {} children and {} streams",
                        child_num, child->getInputHeaders().size(), node->children.size());
}

static bool identifiersIsAmongAllGroupingSets(const GroupingSetsParamsList & grouping_sets_params, const NameSet & identifiers_in_predicate)
{
    for (const auto & grouping_set : grouping_sets_params)
    {
        for (const auto & identifier : identifiers_in_predicate)
        {
            if (std::find(grouping_set.used_keys.begin(), grouping_set.used_keys.end(), identifier) == grouping_set.used_keys.end())
                return false;
        }
    }
    return true;
}

/// An implied hint reads its arguments from its own DAG, not from children. A user hint never passes a key step.
static void addImpliedIndexHintInputs(const ActionsDAG::Node & node, NameSet & res)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION)
        return;
    const auto * index_hint = FunctionIndexHint::tryGet(node.function_base);
    if (!index_hint || !index_hint->isImplied())
        return;
    for (const auto * input : index_hint->getActions().getInputs())
        res.emplace(input->result_name);
    for (const auto & inner : index_hint->getActions().getNodes())
        addImpliedIndexHintInputs(inner, res);
}

static NameSet findIdentifiersOfNode(const ActionsDAG::Node * node, NameSet & implied_index_hint_inputs)
{
    NameSet res;
    visitReachableNodes({node}, [&](const ActionsDAG::Node * cur)
    {
        /// We treat all INPUT as identifier
        if (cur->type == ActionsDAG::ActionType::INPUT)
            res.emplace(cur->result_name);
        else
            addImpliedIndexHintInputs(*cur, implied_index_hint_inputs);
        return VisitResult::Continue;
    });
    return res;
}

namespace
{
/// Returns true if the filter column is present in the output and it is a constant.
/// Returns false if the filter column is removed from the output or it is not a constant.
bool isFilterColumnConst(const FilterStep & filter)
{
    if (filter.removesFilterColumn())
        return false;

    return filter.getOutputHeader()->getByName(filter.getFilterColumnName()).column->isConst();
}

void materializeFilterColumnIfNeededAfterPushDown(FilterStep & filter, const bool was_filter_const_before, const bool is_filter_const_after)
{
    /// A removed filter column leaves only result columns of that name, which keep their own expression.
    if (was_filter_const_before || !is_filter_const_after || filter.removesFilterColumn())
        return;

    auto & expression = filter.getExpression();
    const auto & filter_node = expression.findInOutputs(filter.getFilterColumnName());
    const auto & non_const_filter_node = expression.materializeNode(filter_node, false);
    expression.addOrReplaceInOutputs(non_const_filter_node);
}

/// When the filter column was const before push-down (e.g., `and(const_false, ..., aggregate)` short-circuits to 0)
/// but the remaining expression after extracting the constant parts is non-const, we must constify it back.
/// Otherwise, parent steps that cached the original (const) output header will see a non-const column, causing
/// a "Block structure mismatch" exception or "non constant in source stream but must be constant in result" error.
bool constifyFilterColumnAfterPushDown(ActionsDAG & expression, const String & filter_column_name, const ColumnPtr & original_const_column)
{
    auto * filter_node = const_cast<ActionsDAG::Node *>(expression.tryFindInOutputs(filter_column_name));
    if (!filter_node || filter_node->type == ActionsDAG::ActionType::INPUT)
        return false;

    ActionsDAG::Node const_node;
    const_node.type = ActionsDAG::ActionType::COLUMN;
    const_node.result_name = filter_node->result_name;
    const_node.result_type = filter_node->result_type;
    const_node.column = filter_node->result_type->createColumnConst(0, (*original_const_column)[0]);

    *filter_node = std::move(const_node);
    return true;
}
}

static std::optional<ActionsDAG::ActionsForFilterPushDown> splitFilter(
    QueryPlan::Node * parent_node,
    bool step_changes_the_number_of_rows,
    const Names & available_inputs,
    ActionsDAG::PushDownIndexHints index_hints,
    size_t child_idx = 0)
{
    QueryPlan::Node * child_node = parent_node->children.front();
    checkChildrenSize(child_node, child_idx + 1);

    auto & parent = parent_node->step;
    auto & child = child_node->step;

    auto * filter = assert_cast<FilterStep *>(parent.get());
    auto & expression = filter->getExpression();
    const auto & filter_column_name = filter->getFilterColumnName();
    const bool removes_filter = filter->removesFilterColumn();

    const auto & all_inputs = child->getInputHeaders()[child_idx]->getColumnsWithTypeAndName();
    const bool allow_deterministic_functions = !step_changes_the_number_of_rows;
    const bool is_filter_column_const_before = isFilterColumnConst(*filter);

    /// Capture the original constant column value before push-down modifies the expression DAG.
    ColumnPtr original_filter_const_column;
    if (is_filter_column_const_before)
        original_filter_const_column = filter->getOutputHeader()->getByName(filter_column_name).column;

    auto result = expression.splitActionsForFilterPushDown(
        filter_column_name, removes_filter, available_inputs, all_inputs, allow_deterministic_functions, index_hints);
    if (result)
    {
        if (is_filter_column_const_before && !result->is_filter_const_after_push_down)
        {
            /// The filter column was const before push-down (e.g., AND short-circuits to constant false)
            /// but became non-const after extracting the constant parts. Restore constness.
            result->is_filter_const_after_push_down
                = constifyFilterColumnAfterPushDown(expression, filter_column_name, original_filter_const_column);
        }
        else
        {
            bool is_filter_const_after = result->is_filter_const_after_push_down;

            /// After push-down, the remaining expression may produce a Const filter column
            /// even though `is_filter_const_after_push_down` is false (that flag is only set
            /// when ALL conjunctions are pushed down). This happens when the remaining expression
            /// contains a NULL constant argument — `defaultImplementationForNulls` short-circuits
            /// to a ColumnConst, e.g. `plus(count(), NULL)` becomes Const(NULL).
            /// If uncorrected, the Const output header propagates to parent steps (e.g. UnionStep)
            /// causing a "Block structure mismatch" exception.
            if (!is_filter_column_const_before && !is_filter_const_after && !removes_filter)
            {
                auto test_header = expression.updateHeader(*filter->getInputHeaders().front());
                const auto * filter_col = test_header.findByName(filter_column_name);
                if (filter_col && filter_col->column && isColumnConst(*filter_col->column))
                    is_filter_const_after = true;
            }

            materializeFilterColumnIfNeededAfterPushDown(*filter, is_filter_column_const_before, is_filter_const_after);
        }
    }
    return result;
}

static size_t addNewFilterStepOrThrow(
    QueryPlan::Node * parent_node,
    QueryPlan::Nodes & nodes,
    ActionsDAG::ActionsForFilterPushDown split_filter,
    size_t child_idx = 0, bool update_parent_filter = true)
{
    QueryPlan::Node * child_node = parent_node->children.front();
    checkChildrenSize(child_node, child_idx + 1);

    auto & parent = parent_node->step;
    auto & child = child_node->step;

    auto * filter = assert_cast<FilterStep *>(parent.get());
    auto & expression = filter->getExpression();
    const auto & filter_column_name = filter->getFilterColumnName();

    const auto * filter_node = expression.tryFindInOutputs(filter_column_name);
    if (update_parent_filter && !filter_node && !filter->removesFilterColumn())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Filter column {} was removed from ActionsDAG but it is needed in result. DAG:\n{}",
                        filter_column_name, expression.dumpDAG());

    /// Add new Filter step before Child.
    /// Expression/Filter -> Child -> Something
    auto & node = nodes.emplace_back();
    node.children.emplace_back(&node);

    std::swap(node.children[0], child_node->children[child_idx]);
    /// Expression/Filter -> Child -> Filter -> Something

    /// New filter column is the first one.
    String split_filter_column_name = split_filter.dag.getOutputs()[split_filter.filter_pos]->result_name;
    auto new_filter = std::make_unique<FilterStep>(
        node.children.at(0)->step->getOutputHeader(), std::move(split_filter.dag), std::move(split_filter_column_name), split_filter.remove_filter);
    new_filter->setOptimizeConstantColumnsAfterFilter(filter->getOptimizeConstantColumnsAfterFilter());
    node.step = std::move(new_filter);
    node.step->setStepDescription(*filter);

    child->updateInputHeader(node.step->getOutputHeader(), child_idx);

    if (update_parent_filter)
    {
        if (!filter_node || split_filter.is_filter_const_after_push_down)
        {
            /// This means that all predicates of filter were pushed down.
            /// Replace current actions to expression, as we don't need to filter anything.
            auto new_step = std::make_unique<ExpressionStep>(child->getOutputHeader(), std::move(expression));
            new_step->setStepDescription(*filter);
            parent = std::move(new_step);
        }
        else
        {
            filter->updateInputHeader(child->getOutputHeader());
        }
    }

    return 3;
}

static size_t tryAddNewFilterStep(
    QueryPlan::Node * parent_node,
    bool step_changes_the_number_of_rows,
    QueryPlan::Nodes & nodes,
    const Names & allowed_inputs,
    ActionsDAG::PushDownIndexHints index_hints = ActionsDAG::PushDownIndexHints::All,
    size_t child_idx = 0)
{
    if (auto split_filter = splitFilter(parent_node, step_changes_the_number_of_rows, allowed_inputs, index_hints, child_idx))
        return addNewFilterStepOrThrow(parent_node, nodes, std::move(*split_filter), child_idx);
    return 0;
}


/// Push down filter through specified type of step
template <typename Step>
static size_t simplePushDownOverStep(QueryPlan::Node * parent_node, bool step_changes_the_number_of_rows, QueryPlan::Nodes & nodes, QueryPlanStepPtr & child)
{
    if (typeid_cast<Step *>(child.get()))
    {
        Names allowed_inputs = child->getOutputHeader()->getNames();
        if (auto updated_steps = tryAddNewFilterStep(parent_node, step_changes_the_number_of_rows, nodes, allowed_inputs))
            return updated_steps;
    }
    return 0;
}

/// Disjoint Set Union (Union-Find) data structure for JoinActionRef.
/// Used to find equivalent expressions in JOIN conditions.
/// For example, if (a = b) and (b = c), then a, b, c belong to the same equivalence class.
class EquivalentJoinKeySet
{
public:
    JoinActionRef findOrAdd(JoinActionRef ref)
    {
        auto it = parent.find(ref);
        if (it == parent.end())
        {
            parent.emplace(ref, ref);
            return ref;
        }

        if (it->second == ref)
            return ref;

        JoinActionRef root = findOrAdd(it->second);
        parent.insert_or_assign(ref, root);
        return root;
    }

    JoinActionRef unite(JoinActionRef a, JoinActionRef b)
    {
        JoinActionRef root_a = findOrAdd(std::move(a));
        JoinActionRef root_b = findOrAdd(std::move(b));

        if (root_a == root_b)
            return root_a;

        size_t rank_a = rank[root_a];
        size_t rank_b = rank[root_b];

        if (rank_a < rank_b)
            std::swap(root_a, root_b);

        parent.insert_or_assign(root_b, root_a);

        if (rank_a == rank_b)
            ++rank[root_a];

        return root_a;
    }

    bool connected(JoinActionRef a, JoinActionRef b)
    {
        return findOrAdd(std::move(a)) == findOrAdd(std::move(b));
    }

    UnorderedMapWithMemoryTracking<JoinActionRef, VectorWithMemoryTracking<JoinActionRef>> getClasses()
    {
        UnorderedMapWithMemoryTracking<JoinActionRef, VectorWithMemoryTracking<JoinActionRef>> classes;
        for (auto & [ref, _] : parent)
            classes[findOrAdd(ref)].push_back(ref);
        return classes;
    }

    VectorWithMemoryTracking<JoinActionRef> getClass(JoinActionRef ref)
    {
        VectorWithMemoryTracking<JoinActionRef> res;
        JoinActionRef root = findOrAdd(std::move(ref));
        for (auto & [other_ref, _] : parent)
        {
            if (findOrAdd(other_ref) == root)
                res.push_back(other_ref);
        }
        return res;
    }

private:
    UnorderedMapWithMemoryTracking<JoinActionRef, JoinActionRef> parent;
    UnorderedMapWithMemoryTracking<JoinActionRef, size_t> rank;
};

using JoinActionRefPair = std::pair<JoinActionRef, JoinActionRef>;

struct JoinActionRefPairHash
{
    size_t operator()(const JoinActionRefPair & p) const noexcept
    {
        return std::hash<JoinActionRef>{}(p.first) ^ std::hash<JoinActionRef>{}(p.second);
    }
};

/// `IDataType::equals` ignores the time zone of `DateTime` and custom names such as `Bool`, but functions
/// over the key do not, so one key can stand in for another only if the full type names match.
static bool areTypesIdentical(const IDataType & lhs, const IDataType & rhs)
{
    return lhs.getName() == rhs.getName();
}

/// Keys that a JOIN matches can still differ: floats in the sign of zero and in NaN payloads, `Dynamic` and `JSON`
/// in representation. A predicate can tell them apart, so such a key does not stand in for the other one.
static bool canSubstituteJoinKey(const IDataType & key_type)
{
    return !anyInTypeTree(key_type, [](const IDataType & type) { return isFloat(type) || isDynamic(type) || isObject(type); });
}

/// Invokes `callback(lhs, rhs)` per Equals / NullSafeEquals predicate, `lhs` normalised to the left side.
template <typename Callback>
static void forEachEquiJoinKey(const JoinOperator & join_operator, Callback && callback)
{
    for (const auto & predicate : join_operator.expression)
    {
        auto [predicate_op, lhs, rhs] = predicate.asBinaryPredicate();
        if (predicate_op != JoinConditionOperator::Equals && predicate_op != JoinConditionOperator::NullSafeEquals)
            continue;
        if (lhs.fromRight() && rhs.fromLeft())
            std::swap(lhs, rhs);
        else if (!lhs.fromLeft() || !rhs.fromRight())
            continue;
        callback(lhs, rhs);
    }
}

static VectorWithMemoryTracking<JoinActionRefPair> getJoiningKeysForJoinStep(const JoinOperator & join_operator)
{
    VectorWithMemoryTracking<JoinActionRefPair> joining_keys;
    forEachEquiJoinKey(join_operator, [&](const JoinActionRef & lhs, const JoinActionRef & rhs)
    {
        if (!areTypesIdentical(*lhs.getColumn().type, *rhs.getColumn().type) || !canSubstituteJoinKey(*lhs.getColumn().type))
            return;
        joining_keys.emplace_back(lhs, rhs);
    });
    return joining_keys;
}

static VectorWithMemoryTracking<JoinActionRefPair> buildEquialentSetsForJoinStepLogical(
    EquivalentJoinKeySet & equivalent_sets,
    const JoinStepLogical * join_step,
    const VectorWithMemoryTracking<QueryPlan::Node *> & child_nodes,
    int lookup_depth = 0)
{
    auto join_inputs = join_step->getInputActions();
    auto join_input_it = join_inputs.begin();

    for (const auto * child_node : child_nodes)
    {
        /// Sanity check to avoid expensive computations on too deep plans
        if (lookup_depth >= 32)
            break;

        const auto * child_join = typeid_cast<const JoinStepLogical *>(child_node->step.get());
        if (!child_join)
            continue;
        auto join_strictness = child_join->getJoinOperator().strictness;
        auto join_kind = child_join->getJoinOperator().kind;
        if (join_kind != JoinKind::Inner || (join_strictness != JoinStrictness::All && join_strictness != JoinStrictness::Any))
            continue;

        for (const auto & output : child_join->getOutputActions())
        {
            while (join_input_it != join_inputs.end() && output.getColumnName() != join_input_it->getColumnName())
                ++join_input_it;
            if (join_input_it == join_inputs.end())
                break;
            equivalent_sets.unite(*join_input_it, output);
        }
        buildEquialentSetsForJoinStepLogical(equivalent_sets, child_join, child_node->children, lookup_depth + 1);
    }

    auto joining_keys = getJoiningKeysForJoinStep(join_step->getJoinOperator());
    for (const auto & [lhs, rhs] : joining_keys)
        equivalent_sets.unite(lhs, rhs);
    return joining_keys;
}

/// The pushed-down filter computes a key and the JOIN computes it again, so the key must return the same
/// value twice within one query, must not change the number of rows, and one more evaluation must not be observable.
static bool canComputeJoinKeyTwice(const JoinActionRef & key)
{
    static constexpr auto changes_between_evaluations = [](const IFunctionBase & function)
    { return function.isStateful() || !function.isDeterministicInScopeOfQuery() || function.hasObservableSideEffects(); };

    const auto key_dag = JoinExpressionActions::getSubDAG(key);
    for (const auto & node : key_dag.getNodes())
    {
        if (node.type == ActionsDAG::ActionType::FUNCTION)
        {
            if (changes_between_evaluations(*node.function_base))
                return false;
        }
        else if (node.type != ActionsDAG::ActionType::INPUT
            && node.type != ActionsDAG::ActionType::COLUMN
            && node.type != ActionsDAG::ActionType::ALIAS)
            return false;

        if (ActionsDAG::hasUnsafeHiddenLambdaBody(node, changes_between_evaluations))
            return false;
    }
    return true;
}

/// A JOIN key that is an expression, such as `toDate(l.ts)`, is not an input of the filter above the JOIN:
/// the filter computes it again, so no input has the key's name. Returns the nodes of `filter_dag` that
/// compute such a key from `key_names`, with the name of that key.
static UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, String> findJoinKeyExpressionsInFilter(
    const ActionsDAG & filter_dag,
    const JoinStepLogical & join_step,
    const VectorWithMemoryTracking<JoinActionRefPair> & equivalent_expressions,
    const NameSet & key_names)
{
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, String> key_nodes;
    ActionsDAG::NodeRawConstPtrs key_nodes_list;
    NameSet declined_names;
    for (const auto & [lhs, rhs] : equivalent_expressions)
    {
        bool has_expression = false;
        for (const auto & key : {lhs, rhs})
        {
            const auto * node = skipAliases(key.getNode());
            if (node->type == ActionsDAG::ActionType::INPUT || !key_names.contains(key.getColumnName()))
                continue;

            has_expression = true;
            if (key_nodes.emplace(node, key.getColumnName()).second)
                key_nodes_list.push_back(node);
        }

        /// The replacement of a key is looked up by the key's name, so a pair declines both of its names.
        if (has_expression && (!canComputeJoinKeyTwice(lhs) || !canComputeJoinKeyTwice(rhs)))
        {
            declined_names.insert(lhs.getColumnName());
            declined_names.insert(rhs.getColumnName());
        }
    }

    if (key_nodes_list.empty())
        return {};

    /// The filter reads the output of the JOIN and a key reads its input, so a column of the filter
    /// is the column of the key only where the JOIN passes that input through under its own name.
    UnorderedMapWithMemoryTracking<std::string_view, const ActionsDAG::Node *> passed_through_inputs;
    for (const auto & output : join_step.getOutputActions())
    {
        const auto * node = output.getNode();
        const auto * input = node->type == ActionsDAG::ActionType::INPUT ? node : nullptr;
        if (auto [it, inserted] = passed_through_inputs.emplace(node->result_name, input); !inserted)
            it->second = nullptr;
    }

    const auto matches = matchTrees(key_nodes_list, filter_dag, /*check_monotonicity=*/ false);

    auto reads_passed_through_inputs = [&](const ActionsDAG::Node * filter_node)
    {
        return visitReachableNodes({filter_node}, [&](const ActionsDAG::Node * node)
        {
            if (node->type != ActionsDAG::ActionType::INPUT)
                return VisitResult::Continue;

            auto input_it = passed_through_inputs.find(node->result_name);
            auto match_it = matches.find(node);
            bool is_passed_through = input_it != passed_through_inputs.end() && input_it->second
                && match_it != matches.end() && match_it->second.node == input_it->second;
            return is_passed_through ? VisitResult::Continue : VisitResult::Stop;
        });
    };

    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, String> result;
    for (const auto & [filter_node, match] : matches)
    {
        if (!match.node || match.monotonicity)
            continue;

        auto key_it = key_nodes.find(match.node);
        if (key_it == key_nodes.end() || declined_names.contains(key_it->second))
            continue;

        if (reads_passed_through_inputs(filter_node))
            result.emplace(filter_node, key_it->second);
    }
    return result;
}

static void projectDagInputs(ActionsDAG & actions_dag)
{
    auto & outputs = actions_dag.getOutputs();
    auto existing_outputs = std::ranges::to<std::unordered_set>(outputs);

    for (const auto * node : actions_dag.getInputs())
    {
        if (existing_outputs.contains(node))
            continue;
        outputs.push_back(node);
    }
}

/// Whether converting `argument_type` to `result_type` only wraps the value in `Nullable`.
static bool isToNullableConversion(const DataTypePtr & argument_type, const DataTypePtr & result_type, bool is_cast)
{
    if (!isNullableOrLowCardinalityNullable(result_type)
        || !areTypesIdentical(*removeNullableOrLowCardinalityNullable(result_type), *argument_type))
        return false;

    /// `CAST` to `Bool` changes the bytes other than 0 and 1 to 1.
    const auto nested_type = removeLowCardinality(argument_type);
    return !is_cast || !(isBool(nested_type) || isSimpleAggregateFunctionOfBool(*nested_type));
}

/// The function under the aliases of `node` if it is `toNullable(x)` or `CAST(x, 'Nullable(T)')` with `x` of type `T`,
/// nullptr otherwise.
static const ActionsDAG::Node * findToNullableCast(const ActionsDAG::Node & node)
{
    const auto * function = &node;
    while (function->type == ActionsDAG::ActionType::ALIAS)
        function = function->children.front();

    if (function->type != ActionsDAG::ActionType::FUNCTION)
        return nullptr;

    const auto & name = function->function_base->getName();
    const bool is_to_nullable = name == "toNullable" && function->children.size() == 1;
    const bool is_cast = (name == "CAST" || name == "_CAST") && function->children.size() == 2;
    if (!is_to_nullable && !is_cast)
        return nullptr;

    return isToNullableConversion(function->children.front()->result_type, function->result_type, is_cast) ? function : nullptr;
}

/// A node rewritten as `toNullable(inner)` if `has_outer_cast`, otherwise as `inner`, with the `Nullable` casts of the JOIN
/// in it lifted up as far as possible. The values stay the same.
struct RewrittenNode
{
    const ActionsDAG::Node * inner;
    bool has_outer_cast;
};
using RewrittenNodes = UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, RewrittenNode>;

/// `f(x)` for the node `f(toNullable(x))`, nothing if `f` may give other values or no argument has an outer cast.
static std::optional<RewrittenNode> liftToNullableCastInFunction(
    ActionsDAG & dag, const ActionsDAG::Node & node, const RewrittenNodes & rewritten_nodes)
{
    if (!node.function || !node.function->isResultIndependentOfNullability(node.function_base->getArgumentTypes(), node.result_type))
        return {};

    ActionsDAG::NodeRawConstPtrs arguments;
    bool has_argument_with_outer_cast = false;
    for (const auto * child : node.children)
    {
        const auto [inner, has_outer_cast] = rewritten_nodes.at(child);
        arguments.push_back(inner);
        has_argument_with_outer_cast |= has_outer_cast;
    }
    if (!has_argument_with_outer_cast)
        return {};

    const auto resolver = node.function_base->recreateOverloadResolver();
    if (!resolver)
        return {};

    const auto & function = dag.addFunction(resolver, std::move(arguments), {});
    if (areTypesIdentical(*function.result_type, *node.result_type))
        return RewrittenNode{&function, false};
    if (areTypesIdentical(*makeNullableOrLowCardinalityNullableSafe(function.result_type), *node.result_type))
        return RewrittenNode{&function, true};
    return {};
}

/// A node with the type and the values of `node`: `inner` if there is no outer cast, `node` itself if it is the cast of the
/// JOIN over `inner`, otherwise `toNullable(inner)`.
static const ActionsDAG::Node * restoreToNullableCast(ActionsDAG & dag, const ActionsDAG::Node & node, const RewrittenNodes & rewritten_nodes)
{
    const auto [inner, has_outer_cast] = rewritten_nodes.at(&node);
    if (!has_outer_cast)
        return inner;

    if (const auto * cast = findToNullableCast(node); cast && cast->children.front() == inner)
        return &node;

    return &dag.addFunction(FunctionFactory::instance().get("toNullable", nullptr), {inner}, {});
}

static RewrittenNode liftToNullableCast(ActionsDAG & dag, const ActionsDAG::Node & node, RewrittenNodes & rewritten_nodes)
{
    if (auto it = rewritten_nodes.find(&node); it != rewritten_nodes.end())
        return it->second;

    RewrittenNode result{&node, false};
    if (node.type == ActionsDAG::ActionType::ALIAS)
    {
        const auto * child = node.children.front();
        const auto [inner, has_outer_cast] = liftToNullableCast(dag, *child, rewritten_nodes);
        /// Without the cast, the value is not the aliased column, so it does not take its name.
        if (has_outer_cast)
            result = {inner, true};
        else if (inner != child)
            result = {&dag.addAlias(*inner, node.result_name), false};
    }

    if (node.type == ActionsDAG::ActionType::FUNCTION)
    {
        for (const auto * child : node.children)
            liftToNullableCast(dag, *child, rewritten_nodes);

        if (const auto lifted_function = liftToNullableCastInFunction(dag, node, rewritten_nodes))
            result = *lifted_function;
        else
        {
            /// `toNullable` could not be lifted over the function itself: put it back on the arguments.
            ActionsDAG::NodeRawConstPtrs arguments;
            for (const auto * child : node.children)
                arguments.push_back(restoreToNullableCast(dag, *child, rewritten_nodes));
            if (arguments != node.children)
                result = {&dag.addFunction(node.function_base, std::move(arguments), {}), false};
        }
    }

    rewritten_nodes[&node] = result;
    return result;
}

using RewrittenPredicates = UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *>;

static const ActionsDAG::Node & removeToNullableCasts(
    ActionsDAG & dag, const ActionsDAG::Node & node, RewrittenNodes & rewritten_nodes, RewrittenPredicates & rewritten_predicates)
{
    if (auto it = rewritten_predicates.find(&node); it != rewritten_predicates.end())
        return *it->second;

    const ActionsDAG::Node * result = &node;
    const bool is_conjunction = node.type == ActionsDAG::ActionType::FUNCTION && node.function_base->getName() == "and";
    const bool is_disjunction = node.type == ActionsDAG::ActionType::FUNCTION && node.function_base->getName() == "or";
    if (is_conjunction || is_disjunction)
    {
        ActionsDAG::NodeRawConstPtrs children;
        for (const auto * child : node.children)
            children.push_back(&removeToNullableCasts(dag, *child, rewritten_nodes, rewritten_predicates));

        if (children != node.children)
            result = &dag.addFunction(FunctionFactory::instance().get(is_conjunction ? "and" : "or", nullptr), std::move(children), {});
    }
    else
    {
        const auto [inner, has_outer_cast] = liftToNullableCast(dag, node, rewritten_nodes);
        result = inner;
        /// The filter step removes its filter column, and an input column is still needed above.
        if (has_outer_cast && inner->type == ActionsDAG::ActionType::INPUT)
            result = &dag.addAlias(*inner, node.result_name);
    }

    rewritten_predicates[&node] = result;
    return *result;
}

/// A filter pushed below a JOIN reads rows that the JOIN has not padded with NULLs yet, so the `Nullable`
/// casts it gets from the JOIN output under `join_use_nulls` never change a value. `rewritten_nodes` maps these casts
/// to their arguments.
static void removeToNullableCasts(ActionsDAG & dag, RewrittenNodes & rewritten_nodes)
{
    RewrittenPredicates rewritten_predicates;
    auto & outputs = dag.getOutputs();
    outputs.front() = &removeToNullableCasts(dag, *outputs.front(), rewritten_nodes, rewritten_predicates);
}

std::optional<ActionsDAG> tryToExtractPartialPredicate(
    const ActionsDAG & original_dag,
    const std::string & filter_name,
    const Names & available_columns,
    bool only_conditions_safe_on_more_rows = false);

void addFilterOnTop(QueryPlan::Node & join_node, size_t child_idx, QueryPlan::Nodes & nodes, ActionsDAG filter_dag);

static size_t tryPushDownOverJoinStep(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, QueryPlan::Node * child_node)
{
    auto & parent = parent_node->step;
    QueryPlanStepPtr & child = child_node->step;
    auto * filter = assert_cast<FilterStep *>(parent.get());

    auto * logical_join = typeid_cast<JoinStepLogical *>(child.get());
    auto * join = typeid_cast<JoinStep *>(child.get());
    auto * filled_join = typeid_cast<FilledJoinStep *>(child.get());

    if (!join && !filled_join && !logical_join)
        return 0;

    /** For equivalent JOIN with condition `ON lhs.x_1 = rhs.y_1 AND lhs.x_2 = rhs.y_2 ...`, we can build equivalent sets of columns and this
      * will allow to push conditions that only use columns from equivalent sets to both sides of JOIN, without considering JOIN type.
      *
      * For example: `FROM lhs INNER JOIN rhs ON lhs.id = rhs.id AND lhs.value = rhs.value`
      * In this example columns `id` and `value` from both tables are equivalent.
      *
      * During filter push down for different JOIN types filter push down logic is different:
      *
      * 1. For INNER JOIN we can push all valid conditions to both sides of JOIN. We also can push all valid conditions that use columns from
      * equivalent sets to both sides of JOIN.
      * 2. For LEFT/RIGHT JOIN we can push conditions that use columns from LEFT/RIGHT stream to LEFT/RIGHT JOIN side. We can also push conditions
      * that use columns from LEFT/RIGHT equivalent sets to RIGHT/LEFT JOIN side.
      *
      * Additional filter push down optimizations:
      * 1. TODO: Support building equivalent sets for more than 2 JOINS. It is possible, but will require more complex analysis step.
      * 2. TODO: Support building equivalent sets for JOINs with more than 1 clause.
      * 3. TODO: It is possible to pull up filter conditions from LEFT/RIGHT stream and push conditions that use columns from LEFT/RIGHT equivalent sets
      * to RIGHT/LEFT JOIN side.
      */

    const auto & join_header = child->getOutputHeader();
    const TableJoin * table_join_ptr = nullptr;
    if (join)
        table_join_ptr = &join->getJoin()->getTableJoin();
    else if (filled_join)
        table_join_ptr = &filled_join->getJoin()->getTableJoin();

    const auto & left_stream_input_header = child->getInputHeaders().front();
    const auto & right_stream_input_header = child->getInputHeaders().back();

    if (table_join_ptr && table_join_ptr->kind() == JoinKind::Full)
        return 0;
    if (logical_join && logical_join->getJoinOperator().kind == JoinKind::Full)
        return 0;

    /// PASTE JOIN aligns rows from both sides by position, and pushing filters
    /// to either side may change relative alignment
    if ((table_join_ptr && table_join_ptr->kind() == JoinKind::Paste)
        || (logical_join && logical_join->getJoinOperator().kind == JoinKind::Paste))
        return 0;

    UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> equivalent_left_stream_column_to_right_stream_column;
    UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> equivalent_right_stream_column_to_left_stream_column;
    VectorWithMemoryTracking<JoinActionRefPair> equivalent_expressions;
    /// a null key of a plain equality matches nothing, same for a key equivalent to it
    NameSet null_rejecting_equivalent_columns;

    bool has_single_clause = table_join_ptr && table_join_ptr->getClauses().size() == 1;
    if (has_single_clause && !filled_join)
    {
        const auto & join_clause = table_join_ptr->getClauses()[0];
        size_t key_names_size = join_clause.key_names_left.size();

        for (size_t i = 0; i < key_names_size; ++i)
        {
            const auto & left_table_key_name = join_clause.key_names_left[i];
            const auto & right_table_key_name = join_clause.key_names_right[i];
            const auto & left_table_column = left_stream_input_header->getByName(left_table_key_name);
            const auto & right_table_column = right_stream_input_header->getByName(right_table_key_name);

            if (!areTypesIdentical(*left_table_column.type, *right_table_column.type))
                continue;

            equivalent_left_stream_column_to_right_stream_column[left_table_key_name] = right_table_column;
            equivalent_right_stream_column_to_left_stream_column[right_table_key_name] = left_table_column;
        }
    }
    else if (logical_join)
    {
        EquivalentJoinKeySet equivalent_sets;
        equivalent_expressions = buildEquialentSetsForJoinStepLogical(equivalent_sets, logical_join, child_node->children);
        UnorderedSetWithMemoryTracking<JoinActionRefPair, JoinActionRefPairHash> equivalent_expressions_set(equivalent_expressions.begin(), equivalent_expressions.end());
        VectorWithMemoryTracking<JoinActionRefPair> extra_equivalent_expressions;
        for (const auto & [lhs, rhs] : equivalent_expressions)
        {
            for (const auto & eq_expr : equivalent_sets.getClass(lhs))
            {
                if (!eq_expr.isFromSameActions(lhs) || !eq_expr.fromRight())
                    continue;
                if (equivalent_expressions_set.contains({lhs, eq_expr}))
                    continue;
                equivalent_expressions_set.emplace(lhs, eq_expr);
                extra_equivalent_expressions.emplace_back(lhs, eq_expr);
            }
            for (const auto & eq_expr : equivalent_sets.getClass(rhs))
            {
                if (!eq_expr.isFromSameActions(rhs) || !eq_expr.fromLeft())
                    continue;
                if (equivalent_expressions_set.contains({eq_expr, rhs}))
                    continue;
                equivalent_expressions_set.emplace(eq_expr, rhs);
                extra_equivalent_expressions.emplace_back(eq_expr, rhs);
            }
        }
        equivalent_expressions.append_range(std::move(extra_equivalent_expressions));

        for (const auto & predicate : logical_join->getJoinOperator().expression)
        {
            auto [predicate_op, lhs, rhs] = predicate.asBinaryPredicate();
            if (predicate_op == JoinConditionOperator::Equals)
                null_rejecting_equivalent_columns.insert({lhs.getColumnName(), rhs.getColumnName()});
        }
        for (const auto & [lhs, rhs] : equivalent_expressions)
        {
            if (null_rejecting_equivalent_columns.contains(lhs.getColumnName())
                || null_rejecting_equivalent_columns.contains(rhs.getColumnName()))
                null_rejecting_equivalent_columns.insert({lhs.getColumnName(), rhs.getColumnName()});
        }
    }

    auto get_available_columns_for_filter = [&](bool push_to_left_stream, bool filter_push_down_input_columns_available, bool require_stable_types = false)
    {
        Names available_input_columns_for_filter;

        if (!filter_push_down_input_columns_available)
            return available_input_columns_for_filter;

        const auto & input_header = push_to_left_stream ? left_stream_input_header : right_stream_input_header;
        const auto & input_columns_names = input_header->getNames();

        for (const auto & name : input_columns_names)
        {
            if (!join_header->has(name))
                continue;

            /// For the legacy JoinStep (not JoinStepLogical), there is no mechanism to adjust
            /// the pushed-down filter expression types. When join_use_nulls changes column types
            /// (e.g. UInt8 in the input becomes Nullable(UInt8) in the join output), pushing a
            /// filter built for the join output directly to the input side causes a type mismatch.
            /// JoinStepLogical handles this via fix_predicate_for_join_logical_step below.
            ///
            /// The disjunction (partial predicate) push-down path has no such type-fixup, so it
            /// passes require_stable_types to also exclude type-changing columns for JoinStepLogical.
            if ((!logical_join || require_stable_types)
                && !input_header->getByName(name).type->equals(*join_header->getByName(name).type))
                continue;

            available_input_columns_for_filter.push_back(name);
        }

        return available_input_columns_for_filter;
    };

    bool left_stream_filter_push_down_input_columns_available = true;
    bool right_stream_filter_push_down_input_columns_available = true;

    if (table_join_ptr && table_join_ptr->kind() == JoinKind::Left)
        right_stream_filter_push_down_input_columns_available = false;
    else if (table_join_ptr && table_join_ptr->kind() == JoinKind::Right)
        left_stream_filter_push_down_input_columns_available = false;

    if (logical_join && logical_join->getJoinOperator().kind == JoinKind::Left)
        right_stream_filter_push_down_input_columns_available = false;
    else if (logical_join && logical_join->getJoinOperator().kind == JoinKind::Right)
        left_stream_filter_push_down_input_columns_available = false;

    /** We disable push down to right table in cases:
      * 1. Right side is already filled. Example: JOIN with Dictionary.
      * 2. ASOF Right join is not supported.
      */
    bool allow_push_down_to_right = join && join->allowPushDownToRight() && table_join_ptr && table_join_ptr->strictness() != JoinStrictness::Asof;
    if (logical_join)
    {
        bool has_logical_lookup = typeid_cast<JoinStepLogicalLookup *>(child_node->children.back()->step.get());
        allow_push_down_to_right = !has_logical_lookup && logical_join->getJoinOperator().strictness != JoinStrictness::Asof;
    }

    if (!allow_push_down_to_right)
        right_stream_filter_push_down_input_columns_available = false;

    Names equivalent_columns_to_push_down;

    UnorderedMapWithMemoryTracking<JoinActionRef, String> equivalent_expressions_alias;
    for (auto & [lhs, rhs] : equivalent_expressions)
    {
        const auto & lhs_original_name = lhs.getColumnName();
        const auto & rhs_original_name = rhs.getColumnName();

        /// Each direction substitutes the opposite side's key into the pushed filter, so it is that side's key
        /// which has to survive being evaluated a second time.
        const bool can_substitute_rhs = canComputeJoinKeyTwice(rhs);
        const bool can_substitute_lhs = canComputeJoinKeyTwice(lhs);

        /* If we originally had an OUTER join with join_use_nulls, which altered the types of the inner joined side,
         * and then converted it to INNER because of WHERE conditions that filter out NULLs, we still should preserve nullability.
         *
         * However, the pushed down filter may use a nullable or original column depending on where it comes from.
         *
         * Consider this example:
         *   SELECT * FROM t1 LEFT JOIN t2 ON t1.id = t2.id WHERE t1.id < 10 AND t2.id > 0
         *
         * Column `t2.id` has a nullable type in the WHERE section, so when we push it through JOIN to the right table,
         * it should remain nullable.
         * In that case filter inherits the toNullable conversion from JoinStepLogical.
         *
         * We can also push down the condition t2.id < 10 which is inferred from the equality condition t1.id = t2.id and t1.id < 10.
         *
         * The `t1.id` is not nullable, as well as in the JOIN ON expression `t1.id = t2.id` are not nullable.
         * So we should replace `t1.id` with the original non-nullable version of `t2.id` column in the `t1.id < 10` expression.
         * In this case we rename this column by adding a unique prefix to it,
         * so we ensure the filter DAG with the replaced column uses the correct one
         * and we can easily distinguish it when merging expressions into it later on.
         */
        auto create_alias = [&](const auto & arg)
        {
            String alias = fmt::format("__filterpushdown_src{}", arg.getColumnName());
            int counter = 0;
            for (; left_stream_input_header->has(alias) || right_stream_input_header->has(alias); ++counter)
                alias = fmt::format("__filterpushdown_src_{}{}", counter, arg.getColumnName());
            return alias;
        };

        bool changes_left_type = logical_join && logical_join->typeChangingSides().contains(JoinTableSide::Left);
        bool changes_right_type = logical_join && logical_join->typeChangingSides().contains(JoinTableSide::Right);

        auto lhs_column = lhs.getColumn();
        auto rhs_column = rhs.getColumn();

        if (changes_left_type)
        {
            auto alias = create_alias(lhs);
            lhs_column.name = alias;
            equivalent_expressions_alias[lhs] = alias;
        }
        if (changes_right_type)
        {
            auto alias = create_alias(rhs);
            rhs_column.name = alias;
            equivalent_expressions_alias[rhs] = alias;
        }

        if (!changes_left_type && can_substitute_rhs)
            equivalent_left_stream_column_to_right_stream_column[lhs_original_name] = rhs_column;
        if (!changes_right_type && can_substitute_lhs)
            equivalent_right_stream_column_to_left_stream_column[rhs_original_name] = lhs_column;
    }

    /// Register the cross-type equi-key pairs that `buildEquialentSetsForJoinStepLogical` skips: its
    /// Union-Find needs the two input types to be equal, plain name substitution does not. Register
    /// also the equal-typed pairs the loop above skips because `join_use_nulls` changes the output type.
    ///
    /// Substitution needs two other things. The replacement must carry the type the replaced name has
    /// in the JOIN output, because that is what the filter's nodes were typed against, and it must
    /// evaluate to the value that output column holds, because the filter's own semantics are defined
    /// on that value.
    ///
    /// A cross-type equi-key gives both once the replacement is cast the way the JOIN casts that key:
    /// the two sides are compared in their least supertype, so `CAST(<opposite side>, supertype)` is
    /// exactly what is behind the JOIN output column. Demanding that the JOIN output type is that
    /// supertype keeps the cast widening - a narrowing one would change what the predicate returns -
    /// and rejects a column the JOIN altered for an unrelated reason. The one alteration accepted is
    /// `join_use_nulls` wrapping the key into `Nullable`: a name is substituted only when the JOIN pads
    /// no row of its side with NULLs (see `equivalent_columns_to_push_down` below), so the cast of the
    /// opposite key to the output type still gives the output value.
    ///
    /// The cast node itself is only added once we know a filter really reaches that side, so the two
    /// lists below carry what is needed to build it.
    struct CrossTypeReplacement
    {
        JoinActionRef source;
        DataTypePtr target_type;
        String name;
    };
    VectorWithMemoryTracking<CrossTypeReplacement> cross_type_replacements_for_left_stream;
    VectorWithMemoryTracking<CrossTypeReplacement> cross_type_replacements_for_right_stream;
    /// Names substituted by a cast of the opposite side's key, as opposed to the equal-typed renames above.
    NameSet cross_type_equivalent_columns;

    /// The map keyed by a name of one side is applied to the filter pushed to the other side, while the
    /// flag admitting its keys is the one of that name's own side, so a pair it rejects stays inert below.
    if (logical_join)
    {
        const auto & join_output_header = *join_header;

        auto create_replacement_name = [&](const String & replaced_name)
        {
            String name = fmt::format("__filterpushdown_cast{}", replaced_name);
            int counter = 0;
            for (; left_stream_input_header->has(name) || right_stream_input_header->has(name); ++counter)
                name = fmt::format("__filterpushdown_cast_{}{}", counter, replaced_name);
            return name;
        };

        /// Makes `replaced_name` substitutable by the opposite side's key, cast to `supertype`.
        auto add_replacement = [&](
            UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> & equivalent_columns,
            VectorWithMemoryTracking<CrossTypeReplacement> & replacements,
            const String & replaced_name,
            const JoinActionRef & source,
            const DataTypePtr & supertype)
        {
            if (equivalent_columns.contains(replaced_name))
                return;

            const auto * replaced = join_output_header.findByName(replaced_name);
            if (!replaced)
                return;
            const auto & target_type = replaced->type;
            if (!areTypesIdentical(*target_type, *supertype)
                && !areTypesIdentical(*target_type, *makeNullableOrLowCardinalityNullableSafe(removeSimpleAggregateFunction(supertype))))
                return;

            if (!canSubstituteJoinKey(*supertype))
                return;

            if (!canComputeJoinKeyTwice(source))
                return;

            cross_type_equivalent_columns.insert(replaced_name);

            /// A source that already has the output type is not cast by the JOIN either, so it can stand in
            /// under its own name, provided that name carries the source's type wherever it also occurs in
            /// the JOIN output, and does occur at that type in the input of the stream this filter is pushed to.
            const auto & source_stream_input_header
                = source.fromLeft() ? *left_stream_input_header : *right_stream_input_header;
            const auto * source_in_output = join_output_header.findByName(source.getColumnName());
            const auto * source_in_stream = source_stream_input_header.findByName(source.getColumnName());
            if (areTypesIdentical(*source.getType(), *target_type)
                && (!source_in_output || areTypesIdentical(*source_in_output->type, *source.getType()))
                && source_in_stream && areTypesIdentical(*source_in_stream->type, *source.getType()))
            {
                equivalent_columns[replaced_name] = source.getColumn();
                return;
            }

            auto name = create_replacement_name(replaced_name);
            equivalent_columns[replaced_name] = ColumnWithTypeAndName(nullptr, target_type, name);
            replacements.push_back({source, target_type, std::move(name)});
        };

        /// Equal-typed pairs are already in the maps unless their side changes type, see the loop above.
        for (const auto & [lhs, rhs] : equivalent_expressions)
        {
            add_replacement(
                equivalent_left_stream_column_to_right_stream_column,
                cross_type_replacements_for_right_stream,
                lhs.getColumnName(), rhs, lhs.getType());
            add_replacement(
                equivalent_right_stream_column_to_left_stream_column,
                cross_type_replacements_for_left_stream,
                rhs.getColumnName(), lhs, rhs.getType());
        }

        forEachEquiJoinKey(logical_join->getJoinOperator(), [&](const JoinActionRef & lhs, const JoinActionRef & rhs)
        {
            /// Equal types are already covered by the equivalent sets above, or not substituted if they are not identical.
            if (lhs.getType()->equals(*rhs.getType()))
                return;

            /// The replacement must be the value of the replaced key in the matched row. For `FixedString` x and `String` y
            /// it is not: `CAST(x, 'String')` is `'a'` while the matched y may be `'a\0\0'`.
            if (!JoinCommon::isExactJoinKeyEquality(lhs.getType(), rhs.getType()))
                return;

            auto supertype = tryGetLeastSupertype(DataTypes{lhs.getType(), rhs.getType()});
            if (!supertype)
                return;

            add_replacement(
                equivalent_left_stream_column_to_right_stream_column,
                cross_type_replacements_for_right_stream,
                lhs.getColumnName(), rhs, supertype);
            add_replacement(
                equivalent_right_stream_column_to_left_stream_column,
                cross_type_replacements_for_left_stream,
                rhs.getColumnName(), lhs, supertype);
        });
    }

    Names left_stream_available_columns_to_push_down = get_available_columns_for_filter(true /*push_to_left_stream*/, left_stream_filter_push_down_input_columns_available);
    Names right_stream_available_columns_to_push_down = get_available_columns_for_filter(false /*push_to_left_stream*/, right_stream_filter_push_down_input_columns_available);

    if (left_stream_filter_push_down_input_columns_available)
    {
        for (const auto & [name, _] : equivalent_left_stream_column_to_right_stream_column)
            equivalent_columns_to_push_down.push_back(name);
    }
    else if (logical_join && logical_join->getJoinOperator().kind == JoinKind::Right && logical_join->getJoinOperator().strictness == JoinStrictness::Semi)
    {
        if (!logical_join->typeChangingSides().contains(JoinTableSide::Left))
        {
            /// In this case we can also push down to left side of JOIN using equivalent sets.
            for (const auto & [name, _] : equivalent_left_stream_column_to_right_stream_column)
                equivalent_columns_to_push_down.push_back(name);
        }
    }

    if (right_stream_filter_push_down_input_columns_available)
    {
        for (const auto & [name, _] : equivalent_right_stream_column_to_left_stream_column)
            equivalent_columns_to_push_down.push_back(name);
    }
    else if (logical_join && logical_join->getJoinOperator().kind == JoinKind::Left && logical_join->getJoinOperator().strictness == JoinStrictness::Semi)
    {
        if (!logical_join->typeChangingSides().contains(JoinTableSide::Right))
        {
            /// In this case we can also push down to right side of JOIN using equivalent sets.
            for (const auto & [name, _] : equivalent_right_stream_column_to_left_stream_column)
                equivalent_columns_to_push_down.push_back(name);
        }
    }

    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, String> equivalent_expression_nodes;
    if (logical_join)
    {
        /// A cross-type key is replaced by a cast, which is only prepared for a key that is a column.
        NameSet expression_key_names;
        for (const auto & name : equivalent_columns_to_push_down)
            if (!cross_type_equivalent_columns.contains(name))
                expression_key_names.insert(name);

        equivalent_expression_nodes = findJoinKeyExpressionsInFilter(
            filter->getExpression(), *logical_join, equivalent_expressions, expression_key_names);
    }

    const bool is_filter_column_const_before = isFilterColumnConst(*filter);

    /// Capture the original constant column value before push-down modifies the expression DAG.
    ColumnPtr original_filter_const_column;
    if (is_filter_column_const_before)
        original_filter_const_column = filter->getOutputHeader()->getByName(filter->getFilterColumnName()).column;

    /// With no input given only the conjuncts that read no column are evaluated, so FALSE means no row passes.
    const bool filter_is_always_false
        = (left_stream_filter_push_down_input_columns_available || right_stream_filter_push_down_input_columns_available)
        && !isSensitiveToEvaluationCount(filter->getExpression())
        && filterResultForNotMatchedRows(filter->getExpression(), filter->getFilterColumnName(), Block{}) == FilterResult::FALSE;

    const JoinKind join_kind = logical_join ? logical_join->getJoinOperator().kind : table_join_ptr->kind();
    const JoinStrictness join_strictness = logical_join ? logical_join->getJoinOperator().strictness : table_join_ptr->strictness();
    const bool left_stream_only_matched = join_kind == JoinKind::Right && join_strictness != JoinStrictness::Semi;
    const bool right_stream_only_matched = join_kind == JoinKind::Left && join_strictness != JoinStrictness::Semi;

    auto join_filter_push_down_actions = filter->getExpression().splitActionsForJOINFilterPushDown(
        filter->getFilterColumnName(),
        filter->removesFilterColumn(),
        left_stream_available_columns_to_push_down,
        *left_stream_input_header,
        right_stream_available_columns_to_push_down,
        *right_stream_input_header,
        equivalent_columns_to_push_down,
        equivalent_left_stream_column_to_right_stream_column,
        equivalent_right_stream_column_to_left_stream_column,
        cross_type_equivalent_columns,
        null_rejecting_equivalent_columns,
        equivalent_expression_nodes,
        left_stream_only_matched,
        right_stream_only_matched,
        filter_is_always_false);

    if (is_filter_column_const_before && !join_filter_push_down_actions.is_filter_const_after_all_push_downs)
    {
        join_filter_push_down_actions.is_filter_const_after_all_push_downs
            = constifyFilterColumnAfterPushDown(filter->getExpression(), filter->getFilterColumnName(), original_filter_const_column);
    }
    else
    {
        materializeFilterColumnIfNeededAfterPushDown(
            *filter, is_filter_column_const_before, join_filter_push_down_actions.is_filter_const_after_all_push_downs);
    }

    size_t updated_steps = 0;

    /// For the logical join step, we need to merge pre-join actions to filter dag.
    /// TODO: this could be refactored and replaced with "expression pushdown to JOIN" optimizations which
    /// 1. push filter/expression into JOIN (as post-filter)
    /// 2. move filter within JOIN step, potentially changing JoinKind
    /// 3. push filter/expression out of JOIN (from pre-filter)
    auto fix_predicate_for_join_logical_step = [&](
        ActionsDAG filter_dag,
        const VectorWithMemoryTracking<JoinActionRef> & required_actions,
        const VectorWithMemoryTracking<const ActionsDAG::Node *> & join_to_nullable_casts)
    {
        ActionsDAG::NodeMapping pre_filter_nodes;
        auto pre_filter_dag = ActionsDAG::cloneSubDAG(
            std::ranges::to<std::vector>(required_actions | std::views::transform([](const auto & action) { return action.getNode(); })),
            pre_filter_nodes,
            /* remove_aliases= */ false);
        projectDagInputs(pre_filter_dag);

        /// Snapshot ARRAY_JOIN nodes from `pre_filter_dag` so we can drop them
        /// after the merge: `removeUnusedActions` would keep them via its
        /// row-changing carve-out, but they are re-evaluated by `JoinStepLogical`'s
        /// per-side Pre Join Actions above, causing duplicate row expansion.
        /// `mergeInplace` uses `list::splice`, so pointer identity stays valid.
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> array_joins_from_pre_filter;
        for (const auto & node : pre_filter_dag.getNodes())
        {
            if (node.type == ActionsDAG::ActionType::ARRAY_JOIN)
                array_joins_from_pre_filter.insert(&node);
        }

        RewrittenNodes rewritten_nodes;
        for (const auto * cast : join_to_nullable_casts)
        {
            const auto * cast_copy = pre_filter_nodes.at(cast);
            rewritten_nodes[cast_copy] = {.inner = cast_copy->children.front(), .has_outer_cast = true};
        }

        filter_dag = ActionsDAG::merge(std::move(pre_filter_dag), std::move(filter_dag));
        auto & outputs = filter_dag.getOutputs();
        outputs.resize(1);
        removeToNullableCasts(filter_dag, rewritten_nodes);

        projectDagInputs(filter_dag);
        filter_dag.removeUnusedActions();

        if (!array_joins_from_pre_filter.empty())
            filter_dag.removeNodes(array_joins_from_pre_filter);

        return filter_dag;
    };

    /// Filter DAG may use columns with types changed by JOIN due to join_use_nulls.
    /// In that case, the actions DAG in JoinStepLogical will have toNullable conversions.
    /// The filter applied after JOIN uses those columns with altered types, so when we push it down through JOIN,
    /// we should also apply the required conversions.
    /// Here we extract required expressions from JoinStepLogical actions DAG and apply them to the filter DAG that expects them to be calculated.
    /// In general, it could be not only toNullable, but arbitrary expressions, which may be the case once expression pushdown to JOIN is implemented.
    /// Also collects the `Nullable` casts of the JOIN in these actions.
    auto get_required_pre_actions = [&](
        const auto & join_actions,
        const auto & filter_dag_inputs,
        VectorWithMemoryTracking<const ActionsDAG::Node *> & join_to_nullable_casts)
    {
        /// In case of duplicate names resolve them in corresponding order
        UnorderedMapWithMemoryTracking<std::string_view, size_t> filter_dag_inputs_map;
        for (const auto * node : filter_dag_inputs)
            filter_dag_inputs_map[node->result_name]++;

        VectorWithMemoryTracking<JoinActionRef> required_actions;
        for (const auto & join_action : join_actions)
        {
            auto it = filter_dag_inputs_map.find(join_action.getColumnName());
            if (it != filter_dag_inputs_map.end() && it->second > 0)
            {
                /// If for any reason we have column with same name multiple times,
                /// return it as many times as it is needed in filter_dag_inputs.
                it->second--;
                required_actions.push_back(join_action);
                if (const auto * cast = findToNullableCast(*join_action.getNode()))
                    join_to_nullable_casts.push_back(cast);
            }
        }
        return required_actions;
    };

    /// Materializes the casts the cross-type equi-key substitutions above refer to by name, so that
    /// `fix_predicate_for_join_logical_step` can compute them from the stream's own input columns.
    /// Also collects the `Nullable` casts it builds.
    auto add_cross_type_replacement_actions = [&](
        const VectorWithMemoryTracking<CrossTypeReplacement> & replacements,
        const auto & filter_dag_inputs,
        VectorWithMemoryTracking<JoinActionRef> & required_actions,
        VectorWithMemoryTracking<const ActionsDAG::Node *> & join_to_nullable_casts)
    {
        for (const auto & replacement : replacements)
        {
            auto is_used = [&](const auto * input) { return input->result_name == replacement.name; };
            if (std::ranges::none_of(filter_dag_inputs, is_used))
                continue;

            /// The cast is built without a context, and that is not a shortcut. There is no cast of
            /// this key to reuse: the JOIN's actions only keep the cast behind its output column,
            /// which converts the opposite side, and the key matching casts are added later, by the
            /// conversion to the physical join - also without a context. So the pushed-down predicate
            /// is built the same way as the values the key matching compares. Nor can a context make
            /// the conversion differ: for the type pairs that have a least supertype, none of the
            /// context-dependent conversion settings apply - they concern parsing from `String` and
            /// serialization to `String`, which never appear as a supertype cast - and the date-time
            /// overflow behavior is pinned by `createInternalCast` whether or not a context is given.
            required_actions.push_back(JoinActionRef::transform({replacement.source},
                [&](ActionsDAG & dag, auto && args)
                {
                    /// A replacement renamed to keep its type unambiguous has nothing to convert.
                    const auto & arg = *args.at(0);
                    if (areTypesIdentical(*arg.result_type, *replacement.target_type))
                        return &dag.addAlias(arg, replacement.name);
                    const auto & cast = dag.addCast(arg, replacement.target_type, replacement.name, nullptr);
                    if (isToNullableConversion(arg.result_type, replacement.target_type, /* is_cast= */ true))
                        join_to_nullable_casts.push_back(&cast);
                    return &cast;
                }));
        }
    };

    if (join_filter_push_down_actions.left_stream_filter_to_push_down)
    {
        if (logical_join)
        {
            const auto & filter_dag_inputs = join_filter_push_down_actions.left_stream_filter_to_push_down->getInputs();
            VectorWithMemoryTracking<const ActionsDAG::Node *> join_to_nullable_casts;
            VectorWithMemoryTracking<JoinActionRef> required_actions_from_join
                = get_required_pre_actions(logical_join->getOutputActions(), filter_dag_inputs, join_to_nullable_casts);
            for (auto [lhs, _] : equivalent_expressions)
            {
                if (auto it = equivalent_expressions_alias.find(lhs); it != equivalent_expressions_alias.end())
                    lhs = JoinActionRef::transform({lhs}, [&](ActionsDAG & dag, auto && args) { return &dag.addAlias(*args.at(0), it->second); });
                required_actions_from_join.push_back(lhs);
            }
            add_cross_type_replacement_actions(cross_type_replacements_for_left_stream, filter_dag_inputs, required_actions_from_join, join_to_nullable_casts);
            *join_filter_push_down_actions.left_stream_filter_to_push_down = fix_predicate_for_join_logical_step(
                std::move(*join_filter_push_down_actions.left_stream_filter_to_push_down), required_actions_from_join, join_to_nullable_casts);
            join_filter_push_down_actions.left_stream_filter_removes_filter = true;
        }

        /// Copy the name: the DAG is moved into the new FilterStep below, whose constructor may fold and
        /// prune the very node this name belongs to, leaving a reference dangling.
        const String result_name = join_filter_push_down_actions.left_stream_filter_to_push_down->getOutputs()[0]->result_name;
        updated_steps += addNewFilterStepOrThrow(
            parent_node,
            nodes,
            {std::move(*join_filter_push_down_actions.left_stream_filter_to_push_down),
             0,
             join_filter_push_down_actions.left_stream_filter_removes_filter,
             false},
            0 /*child_idx*/,
            false /*update_parent_filter*/);
        LOG_DEBUG(&Poco::Logger::get("QueryPlanOptimizations"),
            "Pushed down filter {} to the {} side of join",
            result_name,
            JoinKind::Left);
    }

    if (join_filter_push_down_actions.right_stream_filter_to_push_down && allow_push_down_to_right)
    {
        if (logical_join)
        {
            const auto & filter_dag_inputs = join_filter_push_down_actions.right_stream_filter_to_push_down->getInputs();
            VectorWithMemoryTracking<const ActionsDAG::Node *> join_to_nullable_casts;
            VectorWithMemoryTracking<JoinActionRef> required_actions_from_join
                = get_required_pre_actions(logical_join->getOutputActions(), filter_dag_inputs, join_to_nullable_casts);
            for (auto [_, rhs] : equivalent_expressions)
            {
                if (auto it = equivalent_expressions_alias.find(rhs); it != equivalent_expressions_alias.end())
                    rhs = JoinActionRef::transform({rhs}, [&](ActionsDAG & dag, auto && args) { return &dag.addAlias(*args.at(0), it->second); });
                required_actions_from_join.push_back(rhs);
            }
            add_cross_type_replacement_actions(cross_type_replacements_for_right_stream, filter_dag_inputs, required_actions_from_join, join_to_nullable_casts);
            *join_filter_push_down_actions.right_stream_filter_to_push_down = fix_predicate_for_join_logical_step(
                std::move(*join_filter_push_down_actions.right_stream_filter_to_push_down), required_actions_from_join, join_to_nullable_casts);
            join_filter_push_down_actions.right_stream_filter_removes_filter = true;
        }

        /// Copy the name: the DAG is moved into the new FilterStep below, whose constructor may fold and
        /// prune the very node this name belongs to, leaving a reference dangling.
        const String result_name = join_filter_push_down_actions.right_stream_filter_to_push_down->getOutputs()[0]->result_name;
        updated_steps += addNewFilterStepOrThrow(
            parent_node,
            nodes,
            {std::move(*join_filter_push_down_actions.right_stream_filter_to_push_down),
             0,
             join_filter_push_down_actions.right_stream_filter_removes_filter,
             false},
            1 /*child_idx*/,
            false /*update_parent_filter*/);
        LOG_DEBUG(&Poco::Logger::get("QueryPlanOptimizations"),
            "Pushed down filter {} to the {} side of join",
            result_name,
            JoinKind::Right);
    }

    if (updated_steps > 0)
    {
        const auto & filter_column_name = filter->getFilterColumnName();
        auto & filter_expression = filter->getExpression();

        const auto * filter_node = filter_expression.tryFindInOutputs(filter_column_name);
        if (!filter_node && !filter->removesFilterColumn())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Filter column {} was removed from ActionsDAG but it is needed in result. DAG:\n{}",
                        filter_column_name, filter_expression.dumpDAG());


        /// Filter column was replaced to constant.
        if (!filter_node || join_filter_push_down_actions.is_filter_const_after_all_push_downs)
        {
            /// This means that all predicates of filter were pushed down.
            /// Replace current actions to expression, as we don't need to filter anything.
            auto expression_step = std::make_unique<ExpressionStep>(child->getOutputHeader(), std::move(filter_expression));
            expression_step->setStepDescription(*filter);
            parent = std::move(expression_step);
            filter = nullptr;
        }
        else
        {
            filter->updateInputHeader(child->getOutputHeader());
        }
    }

    const bool disj_pushdown_enabled = (join && join->useJoinDisjunctionsPushDown()) || (logical_join && logical_join->getSettings().use_join_disjunctions_push_down);
    size_t pushed_partial_filters = 0;
    if (filter && disj_pushdown_enabled)
    {
        if ((join && join->isDisjunctionsOptimizationApplied()) ||
            (logical_join && logical_join->isDisjunctionsOptimizationApplied()) ||
            (filled_join && filled_join->isDisjunctionsOptimizationApplied()))
        {
            return updated_steps;
        }

        /// Unlike the main push-down above, addFilterOnTop builds the partial FilterStep directly
        /// against the join input header without fix_predicate_for_join_logical_step. So a function
        /// node whose type was computed for the join output (e.g. equals over a USING key widened to
        /// Nullable) would be applied to the non-widened input column and trip the result-type check
        /// in updateHeader. Restrict the partial predicate to columns with stable types across the join.
        Names left_stream_stable_columns_to_push_down = get_available_columns_for_filter(
            true /*push_to_left_stream*/, left_stream_filter_push_down_input_columns_available, /*require_stable_types=*/true);
        Names right_stream_stable_columns_to_push_down = get_available_columns_for_filter(
            false /*push_to_left_stream*/, right_stream_filter_push_down_input_columns_available, /*require_stable_types=*/true);

        /// An empty column set does not mean "nothing is pushable": a column-free conjunct such as a folded
        /// `WHERE 0` still passes `tryToExtractPartialPredicate`, because it depends on no column at all.
        /// A side whose push-down is disabled must not receive it either: for a prepared lookup on the
        /// right (`JoinStepLogicalLookup`) the inserted `Filter` would hide the storage from the direct-join
        /// detection, and a forced `join_algorithm = 'direct'` would fail with `NOT_IMPLEMENTED` instead
        /// of returning an empty result. The estimator still sees the empty read from the other side.
        if (left_stream_filter_push_down_input_columns_available)
        {
            auto left_partial_filter_dag = tryToExtractPartialPredicate(filter->getExpression(), filter->getFilterColumnName(), left_stream_stable_columns_to_push_down);
            if (left_partial_filter_dag.has_value())
            {
                const auto partial_predicate_column_name = left_partial_filter_dag->getOutputs().front()->result_name;
                addFilterOnTop(*child_node, 0, nodes, std::move(*left_partial_filter_dag));
                ++updated_steps;
                ++pushed_partial_filters;
                LOG_DEBUG(&Poco::Logger::get("QueryPlanOptimizations"),
                    "Pushed down partial filter {} to the {} side of join",
                    partial_predicate_column_name,
                    JoinKind::Left);
            }
        }

        if (right_stream_filter_push_down_input_columns_available)
        {
            auto right_partial_filter_dag = tryToExtractPartialPredicate(filter->getExpression(), filter->getFilterColumnName(), right_stream_stable_columns_to_push_down);
            if (right_partial_filter_dag.has_value())
            {
                const auto partial_predicate_column_name = right_partial_filter_dag->getOutputs().front()->result_name;
                addFilterOnTop(*child_node, 1, nodes, std::move(*right_partial_filter_dag));
                ++updated_steps;
                ++pushed_partial_filters;
                LOG_DEBUG(&Poco::Logger::get("QueryPlanOptimizations"),
                    "Pushed down partial filter {} to the {} side of join",
                    partial_predicate_column_name,
                    JoinKind::Right);
            }
        }

        if (join)
            join->setDisjunctionsOptimizationApplied(true);
        if (logical_join)
            logical_join->setDisjunctionsOptimizationApplied(true);
        if (filled_join)
            filled_join->setDisjunctionsOptimizationApplied(true);

        /// A partial filter is inserted two levels below this node, as a new child of the join, with the
        /// expression that renames the read's columns under it. The return value is how many layers the
        /// traversal comes back down, so reporting one leaves the new filter unvisited: it is never
        /// merged with that expression, stays one step away from the read, and `optimizePrewhere` - which
        /// only takes a filter adjacent to the read - cannot move it. Three reaches it, the same depth
        /// the union push above reports for the filters it inserts.
        if (pushed_partial_filters)
            updated_steps = std::max<size_t>(updated_steps, 3);
    }

    return updated_steps;
}

/// Whether the filter calls a function reporting where `Dynamic` or `JSON` keeps a value (a dedicated
/// variant or path versus the shared data). These keep `isDeterministic`, so `getInputsReadByRepresentation`
/// does not see them, but a set operation matches values stored differently in its branches as equal.
static bool readsDynamicStorageLayout(const ActionsDAG & dag)
{
    static constexpr std::array<std::string_view, 5> layout_readers{
        "isDynamicElementInSharedData",
        "JSONDynamicPaths",
        "JSONDynamicPathsWithTypes",
        "JSONSharedDataPaths",
        "JSONSharedDataPathsWithTypes",
    };
    auto is_layout_reader = [](const IFunctionBase & function) { return std::ranges::find(layout_readers, function.getName()) != layout_readers.end(); };

    for (const auto & node : dag.getNodes())
    {
        if (node.type == ActionsDAG::ActionType::FUNCTION && is_layout_reader(*node.function_base))
            return true;
        if (ActionsDAG::hasUnsafeHiddenLambdaBody(node, is_layout_reader))
            return true;
    }
    return false;
}

/// A set operation matches `-0.` with `0.`, but a predicate such as `1 / x < 0` tells them apart.
static bool predicateReadsFloatingPointValue(const FilterStep & filter)
{
    const auto * predicate = filter.getExpression().tryFindInOutputs(filter.getFilterColumnName());
    if (!predicate)
        return true;

    return anyReachableNode({predicate}, [](const ActionsDAG::Node * node)
    {
        return node->type == ActionsDAG::ActionType::INPUT
            && anyInTypeTree(*node->result_type, [](const IDataType & type) { return isFloat(type); });
    });
}

static size_t tryPushDownOverIntersectOrExceptStep(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, QueryPlan::Node * child_node)
{
    auto & parent = parent_node->step;
    QueryPlanStepPtr & child = child_node->step;
    auto * filter = assert_cast<FilterStep *>(parent.get());

    auto * intersect_or_except = typeid_cast<IntersectOrExceptStep *>(child.get());
    if (!intersect_or_except)
        return 0;

    /// IntersectOrExcept does not change the header and its branches are positionally aligned,
    /// so a filter above it can be cloned into every branch, exactly as for UnionStep.
    ///
    /// TODO(#117559): a pushed-down filter also runs on branch rows the set operation removes,
    /// so a predicate that throws on some values raises there instead of returning rows.
    if (isSensitiveToEvaluationCount(filter->getExpression()))
        return 0;

    /// The set operation returns full columns while a branch may emit constant ones, so a filter reading the
    /// representation (e.g. `isConstant`) would see a different one there.
    if (!ActionsDAG::getInputsReadByRepresentation(filter->getExpression().getOutputs()).empty())
        return 0;
    if (readsDynamicStorageLayout(filter->getExpression()))
        return 0;
    if (predicateReadsFloatingPointValue(*filter))
        return 0;

    /// A set operation matches NULL keys whatever lies under the null map, so the cloned filter must not read it.
    if (dagReadsUnspecifiedValueUnderNull(filter->getExpression()))
        return 0;

    /// In a branch that produces totals the filter could sink below TotalsHaving and change the totals.
    for (auto * branch : child_node->children)
        if (canProduceTotals(*branch))
            return 0;

    /// Forcing the filter's output header onto a branch whose input header is not the output one
    /// would reinstate a constness that branch does not emit, as for UnionStep.
    const auto & set_key_header = *intersect_or_except->getOutputHeader();
    for (const auto & input_header : child->getInputHeaders())
        if (!blocksHaveEqualStructure(*input_header, set_key_header))
            return 0;

    /// IntersectOrExcept compares whole rows positionally: its entire header is the set key, and
    /// the pushed filter's output header becomes the new one. Dropping a set-key column coarsens
    /// the comparison; projecting them all away (e.g. a count() parent) computes the set over zero
    /// columns and aborts on num_srcs > 0. Consistent renaming or reordering is harmless, so only
    /// the column count and positional types must be preserved.
    auto expected_output = filter->getOutputHeader();
    if (expected_output->columns() != set_key_header.columns())
        return 0;
    for (size_t i = 0; i < set_key_header.columns(); ++i)
    {
        if (!expected_output->getByPosition(i).type->equals(*set_key_header.getByPosition(i).type))
            return 0;
    }

    /// The same width and types are not enough: the new set key must be a permutation of the
    /// original, so every column resolves to a branch input and each input is used exactly once.
    UnorderedMapWithMemoryTracking<std::string_view, const ActionsDAG::Node *> output_by_name;
    for (const auto * out : filter->getExpression().getOutputs())
        output_by_name.emplace(out->result_name, out);

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> used_inputs;
    for (const auto & col : *expected_output)
    {
        auto it = output_by_name.find(col.name);
        if (it == output_by_name.end())
            return 0;
        const auto * input = resolvePassThroughInput(it->second);
        if (!input || !used_inputs.emplace(input).second)
            return 0;
    }

    auto input_headers = child->getInputHeaders();

    for (auto & input_header : input_headers)
        input_header = expected_output;

    ///                          - Something
    /// Filter - IntersectExcept - Something
    ///                          - Something

    child = std::make_unique<IntersectOrExceptStep>(
        input_headers, intersect_or_except->getOperator(), intersect_or_except->getMaxThreads());

    std::swap(parent, child);
    std::swap(parent_node->children, child_node->children);
    std::swap(parent_node->children.front(), child_node->children.front());

    ///                - Filter - Something
    /// IntersectExcept - Something
    ///                - Something

    for (size_t i = 1; i < parent_node->children.size(); ++i)
    {
        auto & filter_node = nodes.emplace_back();
        filter_node.children.push_back(parent_node->children[i]);
        parent_node->children[i] = &filter_node;

        auto new_filter = std::make_unique<FilterStep>(
            filter_node.children.front()->step->getOutputHeader(),
            filter->getExpression().clone(),
            filter->getFilterColumnName(),
            filter->removesFilterColumn());
        new_filter->setOptimizeConstantColumnsAfterFilter(filter->getOptimizeConstantColumnsAfterFilter());
        filter_node.step = std::move(new_filter);
    }

    ///                - Filter - Something
    /// IntersectExcept - Filter - Something
    ///                - Filter - Something

    return 3;
}

/// Whether a conjunct might fix a column to a single value, and so let a read go in order:
/// `tenant = 42` can, `tenant > 42` or a join runtime filter cannot. Any column counts, in the sorting
/// key or not: the read is inside the fragment and its key is not looked up here. A superset of what
/// `appendFixedColumnsFromFilterExpression`, the analysis read-in-order uses, can find: an `equals` or an
/// `isNotDistinctFrom` anywhere inside, or an input reached the way it looks for one - through aliases and
/// `and`. Such an input is a column of the fragment, which may compute it as an equality.
static bool mayFixColumn(const ActionsDAG::Node * conjunct)
{
    VectorWithMemoryTracking<const ActionsDAG::Node *> stack{conjunct};
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        if (!visited.insert(node).second)
            continue;
        if (node->type == ActionsDAG::ActionType::INPUT)
            return true;
        if (node->type == ActionsDAG::ActionType::ALIAS
            || (node->type == ActionsDAG::ActionType::FUNCTION && node->function_base->getName() == "and"))
            stack.insert(stack.end(), node->children.begin(), node->children.end());
    }

    return anyReachableNode({conjunct}, [](const ActionsDAG::Node * node)
    {
        if (node->type == ActionsDAG::ActionType::FUNCTION)
        {
            const auto & name = node->function_base->getName();
            if (name == "equals" || name == "isNotDistinctFrom")
                return true;
        }
        return false;
    });
}

/// a filter on the column can merge with the expressions below and go below a step that removes rows (e.g. a JOIN),
/// so the steps below must make the column from a source step or an ARRAY JOIN with only functions that cannot throw
static bool isColumnSafeOnMoreRows(const QueryPlan::Node * node, const String & column_name)
{
    NameSet names{column_name};
    while (!names.empty() && !node->children.empty())
    {
        if (node->children.size() != 1)
            return false;

        const ActionsDAG * dag = nullptr;
        if (const auto * expression = typeid_cast<const ExpressionStep *>(node->step.get()))
            dag = &expression->getExpression();
        else if (const auto * filter = typeid_cast<const FilterStep *>(node->step.get()))
            dag = &filter->getExpression();
        else if (const auto * array_join = typeid_cast<const ArrayJoinStep *>(node->step.get()))
        {
            for (const auto & column : array_join->getColumns())
                names.erase(column);
        }
        else
            return false;

        if (dag)
        {
            /// the filter can merge into the step, and then e.g. blockSize sees fewer rows
            if (isSensitiveToEvaluationCount(*dag))
                return false;

            NameSet inputs;
            for (const auto & name : names)
            {
                const auto * output = dag->tryFindInOutputs(name);
                if (!output)
                {
                    /// the step passes through a column that its actions do not read
                    if (std::ranges::any_of(dag->getInputs(), [&](const auto * input) { return input->result_name == name; }))
                        return false;
                    inputs.insert(name);
                    continue;
                }
                if (!canBeMovedToTheFrontOfAndChain(output))
                    return false;
                for (const auto * reachable : findReachableNodes({output}))
                    if (reachable->type == ActionsDAG::ActionType::INPUT)
                        inputs.insert(reachable->result_name);
            }
            names = std::move(inputs);
        }

        node = node->children.front();
    }

    /// other sources (e.g. `Merge` or remote tables) can give a filter to a plan that this walk does not see, where it can go below a JOIN
    const auto * source = node->step.get();
    return names.empty() || typeid_cast<const ReadFromMergeTree *>(source) || typeid_cast<const ReadFromMemoryStorageStep *>(source)
        || typeid_cast<const ReadFromStorageLogStep *>(source) || typeid_cast<const ReadFromSystemNumbersStep *>(source)
        || dynamic_cast<const ReadFromPreparedSource *>(source);
}

template <typename Step>
concept RollupOrCubeStep = std::same_as<Step, RollupStep> || std::same_as<Step, CubeStep>;

/// true if no row with the default value in the column passes the filter
static bool rejectsDefaultOf(const ColumnWithTypeAndName & column, const FilterStep & filter)
{
    return filterResultForNotMatchedRows(filter.getExpression(), filter.getFilterColumnName(), Block{column}, /*allow_unknown_function_arguments=*/ true)
        == FilterResult::FALSE;
}

/// a subtotal row has the default value in each key that its level removes
static Names keysWithRejectedSubtotals(const RollupOrCubeStep auto & step, const FilterStep & filter)
{
    const auto & input_header = *step.getInputHeaders().front();
    const auto & output_header = *step.getOutputHeader();

    NameSet hint_inputs;
    const auto read = findIdentifiersOfNode(&filter.getExpression().findInOutputs(filter.getFilterColumnName()), hint_inputs);

    auto has_rejected_subtotals = [&](const String & key)
    {
        const auto & column = output_header.getByName(key);
        /// group_by_use_nulls changes the type of a key
        if (!read.contains(key) || !column.type->equals(*input_header.getByName(key).type))
            return false;

        /// the aggregation turns a float -0 into 0, and a condition like 1 / k > 0 tells them apart
        if (anyInTypeTree(*column.type, [](const IDataType & type) { return isFloat(type); }))
            return false;

        return rejectsDefaultOf(column, filter);
    };

    return step.getParams().keys | std::views::filter(has_rejected_subtotals) | std::ranges::to<Names>();
}

/// and/or cannot throw, but canThrowIfKnown does not say it
static bool isSafeOnOtherRows(const ActionsDAG::Node * node)
{
    const bool is_logical = node->type == ActionsDAG::ActionType::FUNCTION
        && (node->function_base->getName() == "and" || node->function_base->getName() == "or");
    return is_logical ? std::ranges::all_of(node->children, isSafeOnOtherRows) : canBeMovedToTheFrontOfAndChain(node);
}

/// a copy below the step changes the aggregates of the subtotals that the filter rejects
static bool canThrowOnOtherSubtotals(const ActionsDAG & dag, const AggregateDescriptions & aggregates)
{
    auto is_aggregate = [&](const ActionsDAG::Node * node)
    {
        return node->type == ActionsDAG::ActionType::INPUT && std::ranges::contains(aggregates, node->result_name, &AggregateDescription::column_name);
    };

    return std::ranges::any_of(dag.getOutputs(), [&](const auto * output) { return anyReachableNode({output}, is_aggregate) && !isSafeOnOtherRows(output); });
}

/// the optimizer visits a filter again, so take only the conditions without a copy
static std::optional<ActionsDAG::ActionsForFilterPushDown> takeNewConditionsOn(const Names & keys, const FilterStep & filter, RollupOrCubeStep auto & step)
{
    if (keys.empty())
        return {};

    /// a copy also runs for the rows that the other conditions reject
    auto conditions = tryToExtractPartialPredicate(
        filter.getExpression(), filter.getFilterColumnName(), keys, /*only_conditions_safe_on_more_rows=*/ true);
    if (!conditions)
        return {};

    ActionsDAG::NodeRawConstPtrs new_conditions;
    std::ranges::copy_if(
        ActionsDAG::extractConjunctionAtomsInWrittenOrder(conditions->getOutputs().front()),
        std::back_inserter(new_conditions),
        [&](const ActionsDAG::Node * condition)
        {
            /// below the aggregation a key can be a constant
            return ActionsDAG::getInputsReadByRepresentation(*condition).empty()
                && step.getConditionsCopiedBelow().insert(condition->result_name).second;
        });

    return ActionsDAG::createActionsForConjunction(new_conditions, step.getInputHeaders().front()->getColumnsWithTypeAndName());
}

/// a copy that went further down leaves an empty expression above the aggregation
static const QueryPlan::Node * findAggregationInput(const QueryPlan::Node * node)
{
    while (const auto * expression = typeid_cast<const ExpressionStep *>(node->step.get()))
    {
        if (!isPassthroughActions(expression->getExpression()))
            return nullptr;
        node = node->children.front();
    }
    return typeid_cast<const AggregatingStep *>(node->step.get()) ? node->children.front() : nullptr;
}

/// a row that passes the filter has these keys, so their conditions hold below the step
template <RollupOrCubeStep Step>
static size_t tryCopyKeyConditionsBelow(QueryPlan::Node * filter_node, QueryPlan::Nodes & nodes)
{
    auto & step_node = *filter_node->children.front();
    auto * step = typeid_cast<Step *>(step_node.step.get());
    /// no copy above totals or above a merge of remote aggregates
    const auto * aggregation_input = step ? findAggregationInput(step_node.children.front()) : nullptr;
    if (!aggregation_input)
        return 0;

    const auto & filter = assert_cast<const FilterStep &>(*filter_node->step);
    /// the filter stays above the step, on fewer rows and on other subtotals
    if (isSensitiveToEvaluationCount(filter.getExpression()) || canThrowOnOtherSubtotals(filter.getExpression(), step->getParams().aggregates))
        return 0;

    /// a copy can merge with the expression of a key and go below a step that removes rows
    auto is_safe_below = [&](const String & key) { return isColumnSafeOnMoreRows(aggregation_input, key); };
    auto keys = keysWithRejectedSubtotals(*step, filter) | std::views::filter(is_safe_below) | std::ranges::to<Names>();

    auto key_conditions = takeNewConditionsOn(keys, filter, *step);
    if (!key_conditions)
        return 0;

    return addNewFilterStepOrThrow(filter_node, nodes, std::move(*key_conditions), 0, /*update_parent_filter=*/ false);
}

size_t tryPushDownFilter(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings)
{
    if (parent_node->children.size() != 1)
        return 0;

    QueryPlan::Node * child_node = parent_node->children.front();

    auto & parent = parent_node->step;
    auto & child = child_node->step;

    auto * filter = typeid_cast<FilterStep *>(parent.get());

    if (!filter)
        return 0;

    if (filter->getExpression().hasStatefulFunctions())
        return 0;

    const auto * merging_aggregated = typeid_cast<MergingAggregatedStep *>(child.get());
    const auto * aggregating = typeid_cast<AggregatingStep *>(child.get());

    if (aggregating || merging_aggregated)
    {
        auto index_hints = ActionsDAG::PushDownIndexHints::Implied;

        /// If aggregating is GROUPING SETS, and not all the identifiers exist in all
        /// of the grouping sets, we could not push the filter down.
        bool is_grouping_sets = aggregating ? aggregating->isGroupingSets() : merging_aggregated->isGroupingSets();
        if (is_grouping_sets)
        {
            /// Cannot push down filter if type has been changed. MergingAggregated does not change types.
            if (aggregating && aggregating->isGroupByUseNulls())
                return 0;

            const auto & actions = filter->getExpression();
            const auto & filter_node = actions.findInOutputs(filter->getFilterColumnName());

            NameSet index_hint_inputs;
            auto identifiers_in_predicate = findIdentifiersOfNode(&filter_node, index_hint_inputs);

            const auto & grouping_sets = aggregating ? aggregating->getGroupingSetsParamsList() : merging_aggregated->getGroupingSetsParamsList();
            /// A grouping set without keys returns a row for an empty input, like an aggregation without keys.
            if (std::ranges::any_of(grouping_sets, [](const GroupingSetsParams & grouping_set) { return grouping_set.used_keys.empty(); }))
                return 0;
            if (!identifiersIsAmongAllGroupingSets(grouping_sets, identifiers_in_predicate))
                return 0;

            /// A hint reading a column that some set lacks would prune rows that set aggregates.
            if (!identifiersIsAmongAllGroupingSets(grouping_sets, index_hint_inputs))
                index_hints = ActionsDAG::PushDownIndexHints::None;
        }

        const auto & params = aggregating ? aggregating->getParams() : merging_aggregated->getParams();
        const auto & keys = params.keys;
        /** The filter is applied either to aggregation keys or aggregation result
          * (columns under aggregation is not available in outer scope, so we can't have a filter for them).
          * The filter for the aggregation result is not pushed down, so the only valid case is filtering aggregation keys.
          * In case keys are empty, do not push down the filter.
          * Also with empty keys we can have an issue with `empty_result_for_aggregation_by_empty_set`,
          * since we can gen a result row when everything is filtered.
          */
        if (keys.empty())
            return 0;

        /// A conjunct that stays above, like `blockSize() > 1`, would see only the groups that pass the pushed ones.
        if (dependsOnItsBlock(filter->getExpression()))
            return 0;

        if (auto updated_steps = tryAddNewFilterStep(parent_node, true, nodes, keys, index_hints))
            return updated_steps;
    }

    if (const auto * limit_by = typeid_cast<LimitByStep *>(child.get()))
    {
        if (!settings.filter_push_down_below_limit_by)
            return 0;

        /// A predicate on the LIMIT BY key columns removes whole groups, so the surviving
        /// per-group rows (and therefore the result) are identical whether it runs above or
        /// below the LIMIT BY. But it is only safe to push when every non-empty input group
        /// keeps at least one output row, i.e. `OFFSET 0` and `LIMIT >= 1`. Otherwise a group
        /// can be fully discarded by the step (OFFSET past its size, or `LIMIT 0 BY`), and a
        /// pushed key predicate would then be evaluated on rows the original query never
        /// reached -- changing exception semantics for throwing key expressions
        /// (e.g. `intDiv(1, key)` on a group that OFFSET would have dropped). This mirrors
        /// AggregatingStep, where GROUP BY likewise never empties a non-empty group.
        /// `step_changes_the_number_of_rows = true`: LIMIT BY drops rows, so
        /// non-deterministic key predicates must NOT be pushed.
        const auto & keys = limit_by->getColumns();
        if (keys.empty() || limit_by->getGroupOffset() != 0 || limit_by->getGroupLength() == 0 || dependsOnItsBlock(filter->getExpression()))
            return 0;

        if (auto updated_steps = tryAddNewFilterStep(parent_node, true, nodes, keys, ActionsDAG::PushDownIndexHints::Implied))
            return updated_steps;
    }

    if (typeid_cast<CreatingSetsStep *>(child.get()))
    {
        /// CreatingSets does not change header.
        /// We can push down filter and update header.
        ///                       - Something
        /// Filter - CreatingSets - CreatingSet
        ///                       - CreatingSet
        auto input_streams = child->getInputHeaders();
        input_streams.front() = filter->getOutputHeader();
        child = std::make_unique<CreatingSetsStep>(input_streams);
        std::swap(parent, child);
        std::swap(parent_node->children, child_node->children);
        std::swap(parent_node->children.front(), child_node->children.front());
        ///              - Filter - Something
        /// CreatingSets - CreatingSet
        ///              - CreatingSet
        return 2;
    }

    if (auto * delayed = typeid_cast<DelayedCreatingSetsStep *>(child.get()))
    {
        /// CreatingSets does not change header.
        /// We can push down filter and update header.
        /// Filter - DelayedCreatingSets - Something

        child = std::make_unique<DelayedCreatingSetsStep>(
            filter->getOutputHeader(),
            delayed->detachSets(),
            delayed->getNetworkTransferLimits(),
            delayed->getPreparedSetsCache());

        std::swap(parent, child);
        /// DelayedCreatingSets - Filter - Something
        return 2;
    }

    if (auto * totals_having = typeid_cast<TotalsHavingStep *>(child.get()))
    {
        /// If totals step has HAVING expression, skip it for now.
        /// TODO:
        /// We can merge HAVING expression with current filter.
        /// Also, we can push down part of HAVING which depend only on aggregation keys.
        if (totals_having->getActions() || dependsOnItsBlock(filter->getExpression()))
            return 0;

        /// A join runtime filter must not change the totals.
        for (const auto & dag_node : filter->getExpression().getNodes())
            if (dag_node.type == ActionsDAG::ActionType::FUNCTION && dag_node.function_base
                && dag_node.function_base->getName() == "__applyFilter")
                return 0;

        Names keys;
        const auto & header = totals_having->getInputHeaders().front();
        for (const auto & column : *header)
            if (typeid_cast<const DataTypeAggregateFunction *>(column.type.get()) == nullptr)
                keys.push_back(column.name);

        /// NOTE: this optimization changes TOTALS value. Example:
        ///   `select * from (select y, sum(x) from (
        ///        select number as x, number % 4 as y from numbers(10)
        ///    ) group by y with totals) where y != 2`
        /// Optimization will replace totals row `y, sum(x)` from `(0, 45)` to `(0, 37)`.
        /// It is expected to be OK, because the AST-level push-down that preceded this optimization did the same.
        if (auto updated_steps = tryAddNewFilterStep(parent_node, false, nodes, keys, ActionsDAG::PushDownIndexHints::None))
            return updated_steps;
    }

    if (auto * array_join = typeid_cast<ArrayJoinStep *>(child.get()))
    {
        const auto & keys = array_join->getColumns();
        UnorderedSetWithMemoryTracking<std::string_view> keys_set(keys.begin(), keys.end());

        const auto & array_join_header = array_join->getInputHeaders().front();

        Names allowed_inputs;
        for (const auto & column : *array_join_header)
            if (!keys_set.contains(column.name))
                allowed_inputs.push_back(column.name);

        if (auto updated_steps = tryAddNewFilterStep(parent_node, true, nodes, allowed_inputs))
            return updated_steps;

        /// e.g. an OR over the elements of several arrays: add the part that the input can compute below, keep the filter above
        if (!array_join->hasRelaxedFilterBelow())
        {
            Names safe_inputs;
            for (const auto * input : filter->getExpression().getInputs())
                if (!keys_set.contains(input->result_name) && isColumnSafeOnMoreRows(child_node->children.front(), input->result_name))
                    safe_inputs.push_back(input->result_name);

            auto relaxed_filter = tryToExtractPartialPredicate(
                filter->getExpression(), filter->getFilterColumnName(), safe_inputs, /*only_conditions_safe_on_more_rows=*/ true);
            if (relaxed_filter)
            {
                array_join->setHasRelaxedFilterBelow();
                addFilterOnTop(*child_node, 0, nodes, std::move(*relaxed_filter));
                return 3;
            }
        }
    }

    if (typeid_cast<DistinctStep *>(child.get()) && dependsOnItsBlock(filter->getExpression()))
        return 0;

    if (auto updated_steps = simplePushDownOverStep<DistinctStep>(parent_node, true, nodes, child))
        return updated_steps;

    if (auto updated_steps = simplePushDownOverStep<BuildRuntimeFilterStep>(parent_node, true, nodes, child))
        return updated_steps;

    if (auto updated_steps = tryPushDownOverJoinStep(parent_node, nodes, child_node))
        return updated_steps;

    /// TODO.
    /// We can filter earlier if expression does not depend on WITH FILL columns.
    /// But we cannot just push down condition, because other column may be filled with defaults.
    ///
    /// It is possible to filter columns before and after WITH FILL, but such change is not idempotent.
    /// So, appliying this to pair (Filter -> Filling) several times will create several similar filters.

    if (auto updated_steps = tryCopyKeyConditionsBelow<RollupStep>(parent_node, nodes))
        return updated_steps;

    if (auto updated_steps = tryCopyKeyConditionsBelow<CubeStep>(parent_node, nodes))
        return updated_steps;

    if (typeid_cast<SortingStep *>(child.get()))
    {
        Names allowed_inputs = child->getOutputHeader()->getNames();
        if (auto updated_steps = tryAddNewFilterStep(parent_node, false, nodes, allowed_inputs))
            return updated_steps;
    }

    if (typeid_cast<CreateSetAndFilterOnTheFlyStep *>(child.get()))
    {
        Names allowed_inputs = child->getOutputHeader()->getNames();
        if (auto updated_steps = tryAddNewFilterStep(parent_node, false, nodes, allowed_inputs))
            return updated_steps;
    }

    if (auto * union_step = typeid_cast<UnionStep *>(child.get()))
    {
        /// This rewrite forces every union branch input header to the pushed-down filter's
        /// output header, which assumes the union forwards each branch unchanged. Skip it
        /// when the union normalizes a branch (its output differs from some input header),
        /// e.g. it drops a Const that diverged across branches. Otherwise a branch still
        /// outputting Const would get a full input header and the mismatch would move here.
        const auto & union_output = *union_step->getOutputHeader();
        for (const auto & input_header : union_step->getInputHeaders())
            if (!blocksHaveEqualStructure(*input_header, union_output))
                return 0;

        /// Union does not change header.
        /// We can push down filter and update header.
        auto union_input_headers = child->getInputHeaders();
        auto expected_output = filter->getOutputHeader();

        for (auto & input_header : union_input_headers)
            input_header = expected_output;

        ///                - Something
        /// Filter - Union - Something
        ///                - Something

        child = std::make_unique<UnionStep>(union_input_headers, union_step->getMaxThreads(), union_step->isNarrowingAllowed());

        std::swap(parent, child);
        std::swap(parent_node->children, child_node->children);
        std::swap(parent_node->children.front(), child_node->children.front());

        ///       - Filter - Something
        /// Union - Something
        ///       - Something

        for (size_t i = 1; i < parent_node->children.size(); ++i)
        {
            auto & filter_node = nodes.emplace_back();
            filter_node.children.push_back(parent_node->children[i]);
            parent_node->children[i] = &filter_node;

            auto new_filter = std::make_unique<FilterStep>(
                filter_node.children.front()->step->getOutputHeader(),
                filter->getExpression().clone(),
                filter->getFilterColumnName(),
                filter->removesFilterColumn());
            new_filter->setOptimizeConstantColumnsAfterFilter(filter->getOptimizeConstantColumnsAfterFilter());
            filter_node.step = std::move(new_filter);
        }

        ///       - Filter - Something
        /// Union - Filter - Something
        ///       - Filter - Something

        return 3;
    }

    if (auto updated_steps = tryPushDownOverIntersectOrExceptStep(parent_node, nodes, child_node))
        return updated_steps;

    /// A filter left above the local fragment (see below) would keep this one from reaching it, while the
    /// remote step gathers every filter in the chain above it. So join the two, and split them together.
    if (typeid_cast<FilterStep *>(child.get()) && child_node->children.size() == 1
        && typeid_cast<ReadFromLocalParallelReplicaStep *>(child_node->children.front()->step.get()))
        return tryMergeFilters(parent_node, nodes, settings);

    if (auto * parallel_replicas_local_plan = typeid_cast<ReadFromLocalParallelReplicaStep *>(child.get()))
    {
        if (!parallel_replicas_local_plan->getContext()->getSettingsRef()[Setting::parallel_replicas_filter_pushdown])
            return 0;

        /// The replicas get a condition pushed here only through the splice into the query they are sent,
        /// which carries it conjunct by conjunct and may leave some out. What this copy of the fragment
        /// holds and they do not must not decide how the read is ordered - an equality fixes a sort key
        /// column, the read goes in order, and the initiator announces `WithOrder` to the shared
        /// coordinator against the replicas' `Default`. Nor may they hold what it does not, for the same
        /// reason the other way round. So a conjunct they miss stays above unless it cannot fix any column,
        /// even one outside the sorting key; one that cannot - a join runtime filter, which the splice
        /// never carries, or a range - still prunes here.
        const auto * condition = filter->getExpression().tryFindInOutputs(filter->getFilterColumnName());
        if (!condition)
            return 0;

        const auto missed = parallel_replicas_local_plan->conjunctsTheReplicasMiss(*condition);
        ActionsDAG::NodeRawConstPtrs to_push;
        bool some_stay_above = false;
        for (const auto * atom : ActionsDAG::extractConjunctionAtoms(condition))
        {
            if (std::ranges::find(missed, atom) != missed.end() && mayFixColumn(atom))
                some_stay_above = true;
            else
                to_push.push_back(atom);
        }

        if (to_push.empty())
            return 0;

        if (some_stay_above)
        {
            auto pushed = filter->getExpression().splitActionsForFilterPushDown(
                filter->getFilterColumnName(),
                filter->removesFilterColumn(),
                to_push,
                parallel_replicas_local_plan->getOutputHeader()->getColumnsWithTypeAndName());
            if (!pushed)
                return 0;

            String pushed_column = pushed->dag.getOutputs()[pushed->filter_pos]->result_name;
            parallel_replicas_local_plan->addFilter({std::move(pushed->dag), std::move(pushed_column), pushed->remove_filter});
            filter->updateInputHeader(parallel_replicas_local_plan->getOutputHeader());
            return 2;
        }

        // actual push down will be done when plan for local parallel replica will be optimized
        FilterDAGInfo info{filter->getExpression().clone(), filter->getFilterColumnName(), filter->removesFilterColumn()};
        parallel_replicas_local_plan->addFilter(std::move(info));
        std::swap(*parent_node, *child_node);
        return 1;
    }

    if (auto * read_from_merge = typeid_cast<ReadFromMerge *>(child.get()))
    {
        FilterDAGInfo info{filter->getExpression().clone(), filter->getFilterColumnName(), filter->removesFilterColumn()};
        read_from_merge->addFilter(std::move(info));
        std::swap(*parent_node, *child_node);
        return 1;
    }

    if (auto updated_steps = simplePushDownOverStep<CommonSubplanStep>(parent_node, false, nodes, child))
        return updated_steps;

    return 0;
}

}
