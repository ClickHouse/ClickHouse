#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>

#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/CreateSetAndFilterOnTheFlyStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/QueryPlan/WindowStep.h>
#include <Core/Joins.h>
#include <DataTypes/IDataType.h>
#include <Functions/IFunction.h>
#include <Core/Names.h>
#include <Interpreters/JoinOperator.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB::QueryPlanOptimizations
{

namespace
{

using NodeSet = UnorderedSetWithMemoryTracking<const ActionsDAG::Node *>;
using NullRejectedCache = UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, NodeSet>;

NodeSet collectNullPropagatingInputs(const ActionsDAG::Node * root)
{
    NodeSet result;
    NodeSet visited;
    VectorWithMemoryTracking<const ActionsDAG::Node *> stack{root};

    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();

        if (!visited.insert(node).second || node->isArrayJoin())
            continue;

        switch (node->type)
        {
            case ActionsDAG::ActionType::INPUT:
            case ActionsDAG::ActionType::PLACEHOLDER:
                /// A column that is not `Nullable` here holds no NULL, so it rejects nothing.
                if (isNullableOrLowCardinalityNullable(node->result_type))
                    result.insert(node);
                break;
            case ActionsDAG::ActionType::ALIAS:
                if (!node->children.empty())
                    stack.push_back(node->children.front());
                break;
            case ActionsDAG::ActionType::FUNCTION:
                if (node->function && node->function->isNullPropagating(node->result_type))
                    stack.insert(stack.end(), node->children.begin(), node->children.end());
                break;
            case ActionsDAG::ActionType::COLUMN:
            case ActionsDAG::ActionType::ARRAY_JOIN:
                break;
        }
    }

    return result;
}

const NodeSet & collectNullRejectedInputs(const ActionsDAG::Node * predicate, NullRejectedCache & cache);

/// Inputs that cannot be NULL in a row that passes `predicate`, because a NULL there would make the predicate NULL.
NodeSet doCollectNullRejectedInputs(const ActionsDAG::Node * predicate, NullRejectedCache & cache)
{
    if (predicate->type == ActionsDAG::ActionType::ALIAS && !predicate->children.empty())
        return collectNullRejectedInputs(predicate->children.front(), cache);

    if (predicate->type == ActionsDAG::ActionType::FUNCTION && predicate->function_base)
    {
        const auto & name = predicate->function_base->getName();

        if (name == "and")
        {
            NodeSet result;
            for (const auto * child : predicate->children)
            {
                const auto & child_result = collectNullRejectedInputs(child, cache);
                result.insert(child_result.begin(), child_result.end());
            }
            return result;
        }

        if (name == "or" && !predicate->children.empty())
        {
            NodeSet result = collectNullRejectedInputs(predicate->children.front(), cache);
            for (size_t i = 1; i < predicate->children.size() && !result.empty(); ++i)
            {
                const auto & other = collectNullRejectedInputs(predicate->children[i], cache);
                std::erase_if(result, [&](const auto * input) { return !other.contains(input); });
            }
            return result;
        }

        if (name == "isNotNull" && predicate->children.size() == 1)
            return collectNullPropagatingInputs(predicate->children.front());
    }

    /// The predicate is rejecting wherever it becomes NULL.
    return collectNullPropagatingInputs(predicate);
}

const NodeSet & collectNullRejectedInputs(const ActionsDAG::Node * predicate, NullRejectedCache & cache)
{
    if (auto it = cache.find(predicate); it != cache.end())
        return it->second;

    return cache.emplace(predicate, doCollectNullRejectedInputs(predicate, cache)).first->second;
}


NodeSet collectNullRejectedInputs(const ActionsDAG::Node * predicate)
{
    NullRejectedCache cache;
    return collectNullRejectedInputs(predicate, cache);
}


/// Names produced by more than one output cannot be mapped to a specific propagated column.
NameSet duplicateOutputNames(const ActionsDAG::NodeRawConstPtrs & outputs)
{
    NameSet seen;
    NameSet ambiguous;
    for (const auto * output : outputs)
        if (!seen.insert(output->result_name).second)
            ambiguous.insert(output->result_name);
    return ambiguous;
}

/// Translate a constraint on the outputs of `dag` into a constraint on its inputs.
NameSet remapNullRejectedColumnsThroughActions(const ActionsDAG & dag, const NameSet & null_rejected_columns)
{
    const auto duplicate = duplicateOutputNames(dag.getOutputs());

    NameSet produced_columns;
    NameSet result;
    for (const auto * output : dag.getOutputs())
    {
        produced_columns.insert(output->result_name);
        if (!null_rejected_columns.contains(output->result_name) || duplicate.contains(output->result_name))
            continue;
        for (const auto * input : collectNullPropagatingInputs(output))
            result.insert(input->result_name);
    }

    /// `ActionsDAG::updateHeader` forwards an input column the DAG does not consume to the output header.
    NameSet consumed_columns;
    for (const auto * input : dag.getInputs())
        consumed_columns.insert(input->result_name);

    for (const auto & name : null_rejected_columns)
        if (!produced_columns.contains(name) && !consumed_columns.contains(name))
            result.insert(name);

    return result;
}

void collectNullRejectedColumnsFromFilter(const FilterStep & filter, NameSet & null_rejected_columns)
{
    const auto & dag = filter.getExpression();
    const auto * predicate = dag.tryFindInOutputs(filter.getFilterColumnName());
    if (!predicate)
        return;

    for (const auto * input : collectNullRejectedInputs(predicate))
        null_rejected_columns.insert(input->result_name);
}

}

void collectNullRejectedColumnsFromJoinConditions(const JoinStepLogical & join, NameSet & left, NameSet & right)
{
    const auto & actions = join.getActionsDAG();
    if (actions.hasStatefulFunctions() || dagContainsNonDeterministicFunction(actions))
        return;

    const auto & join_operator = join.getJoinOperator();
    /// The sides for which a null-rejecting condition proves the input column not NULL.
    auto [discards_left, discards_right] = [&]() -> std::pair<bool, bool>
    {
        const auto kind = join_operator.kind;
        switch (join_operator.strictness)
        {
            case JoinStrictness::Unspecified:
            case JoinStrictness::All:
            case JoinStrictness::Any:
            case JoinStrictness::Anti:
                return {isInnerOrRight(kind), isInnerOrLeft(kind)};
            case JoinStrictness::Semi:
                return {isLeftOrRight(kind), isLeftOrRight(kind)};
            default:
                return {false, false};
        }
    }();
    if (!discards_left && !discards_right)
        return;

    auto is_null_rejecting_operator = [](JoinConditionOperator op)
    {
        switch (op)
        {
            case JoinConditionOperator::Equals:
            case JoinConditionOperator::Less:
            case JoinConditionOperator::LessOrEquals:
            case JoinConditionOperator::Greater:
            case JoinConditionOperator::GreaterOrEquals:
                return true;
            default:
                return false;
        }
    };

    /// An equality compared in a `Variant`/`Dynamic`/`JSON` common type matches a NULL key to a NULL key.
    auto matches_null_key = [](const JoinActionRef & operand)
    { return operand && (isVariant(operand.getType()) || isDynamic(operand.getType()) || isObject(operand.getType())); };

    auto collect = [&](this const auto & self, const JoinActionRef & predicate, NameSet & to_left, NameSet & to_right) -> void
    {
        if (predicate.isFunction(JoinConditionOperator::And))
        {
            for (const auto & argument : predicate.getArguments())
                self(argument, to_left, to_right);
            return;
        }

        if (predicate.isFunction(JoinConditionOperator::Or))
        {
            /// A NULL rejects a disjunction only in the columns it rejects in every branch.
            auto arguments = predicate.getArguments();
            NameSet common_left;
            NameSet common_right;
            for (size_t i = 0; i < arguments.size(); ++i)
            {
                NameSet branch_left;
                NameSet branch_right;
                self(arguments[i], branch_left, branch_right);
                if (i == 0)
                {
                    common_left = std::move(branch_left);
                    common_right = std::move(branch_right);
                    continue;
                }
                std::erase_if(common_left, [&](const auto & name) { return !branch_left.contains(name); });
                std::erase_if(common_right, [&](const auto & name) { return !branch_right.contains(name); });
            }
            to_left.insert(common_left.begin(), common_left.end());
            to_right.insert(common_right.begin(), common_right.end());
            return;
        }

        auto [op, lhs, rhs] = predicate.asBinaryPredicate();
        if (!is_null_rejecting_operator(op))
            return;
        if (op == JoinConditionOperator::Equals && (matches_null_key(lhs) || matches_null_key(rhs)))
            return;

        for (const auto & operand : {lhs, rhs})
        {
            if (!operand)
                continue;

            NameSet * side = nullptr;
            if (discards_left && operand.fromLeft())
                side = &to_left;
            else if (discards_right && operand.fromRight())
                side = &to_right;

            if (!side)
                continue;

            for (const auto * input : collectNullPropagatingInputs(operand.getNode()))
                side->insert(input->result_name);
        }
    };

    for (const auto & expression : join_operator.expression)
        collect(expression, left, right);
}

namespace
{

/// Split a constraint on the join's output header between its two inputs.
std::pair<NameSet, NameSet> splitNullRejectedColumnsOnJoin(const JoinStepLogical & join, const NameSet & null_rejected_columns)
{
    NameSet left;
    NameSet right;
    if (null_rejected_columns.empty())
        return {std::move(left), std::move(right)};

    const auto & outputs = join.getActionsDAG().getOutputs();
    const auto duplicate = duplicateOutputNames(outputs);

    for (const auto * output : outputs)
    {
        if (!null_rejected_columns.contains(output->result_name) || duplicate.contains(output->result_name))
            continue;

        /// Only a column this join pads with a real NULL can witness that the padded rows are gone.
        /// `addToNullableIfNeeded` wraps exactly the padded columns in `toNullable`, and a column that
        /// is `Nullable` already is padded with its type default, which is NULL.
        if (!isNullableOrLowCardinalityNullable(output->result_type))
            continue;

        JoinActionRef ref(output, join.getExpressionActions());
        if (ref.fromLeft())
            left.insert(output->result_name);
        else if (ref.fromRight())
            right.insert(output->result_name);
    }
    return {std::move(left), std::move(right)};
}

/// Inputs a `!isDeterministic()` function of `dag` reads: their constness may change its result.
NodeSet collectRepresentationReadInputs(const ActionsDAG & dag)
{
    ActionsDAG::NodeRawConstPtrs roots;
    for (const auto & node : dag.getNodes())
        roots.push_back(&node);
    return ActionsDAG::getInputsReadByRepresentation(roots);
}

/// Every input below `roots`: the constness of a result follows that of its arguments.
NodeSet collectInputs(ActionsDAG::NodeRawConstPtrs roots)
{
    NodeSet result;
    NodeSet visited;
    while (!roots.empty())
    {
        const auto * node = roots.back();
        roots.pop_back();

        if (!visited.insert(node).second)
            continue;

        if (node->type == ActionsDAG::ActionType::INPUT)
            result.insert(node);

        roots.insert(roots.end(), node->children.begin(), node->children.end());
    }
    return result;
}

ActionsDAG::NodeRawConstPtrs outputsNamedIn(const ActionsDAG & dag, const NameSet & names)
{
    ActionsDAG::NodeRawConstPtrs result;
    for (const auto * output : dag.getOutputs())
        if (names.contains(output->result_name))
            result.push_back(output);
    return result;
}

/// Translate representation reads of the outputs of `dag` to its inputs and add the reads of `dag` itself.
NameSet remapRepresentationReadColumnsThroughActions(const ActionsDAG & dag, const NameSet & columns)
{
    NameSet result;
    for (const auto * input : collectRepresentationReadInputs(dag))
        result.insert(input->result_name);
    for (const auto * input : collectInputs(outputsNamedIn(dag, columns)))
        result.insert(input->result_name);

    /// A name the DAG neither produces nor consumes is forwarded by `ActionsDAG::updateHeader`.
    NameSet known_columns;
    for (const auto * output : dag.getOutputs())
        known_columns.insert(output->result_name);
    for (const auto * input : dag.getInputs())
        known_columns.insert(input->result_name);

    for (const auto & name : columns)
        if (!known_columns.contains(name))
            result.insert(name);

    return result;
}

void splitInputsBySide(const JoinStepLogical & join, const NodeSet & inputs, NameSet & left, NameSet & right)
{
    for (const auto * input : inputs)
    {
        JoinActionRef ref(input, join.getExpressionActions());
        if (ref.fromLeft())
            left.insert(input->result_name);
        else if (ref.fromRight())
            right.insert(input->result_name);
    }
}

void convertJoinKind(
    JoinStepLogical & join,
    QueryPlan::Node & node,
    const NameSet & left_null_rejected_columns,
    const NameSet & right_null_rejected_columns,
    bool left_reads_constant,
    bool right_reads_constant)
{
    auto & join_operator = join.getJoinOperator();
    const auto kind = join_operator.kind;
    if (kind != JoinKind::Left && kind != JoinKind::Right && kind != JoinKind::Full)
        return;

    if (join_operator.strictness != JoinStrictness::All)
        return;

    /// A `Join` engine source expects its declared join kind, and only an outer join on a key-value
    /// source must not be converted to prevent the optimizer from reordering it.
    auto is_prepared_join_storage = [&]()
    {
        for (const auto * child : node.children)
        {
            while (!typeid_cast<JoinStepLogicalLookup *>(child->step.get()) && child->children.size() == 1)
                child = child->children.front();

            if (auto * lookup_step = typeid_cast<JoinStepLogicalLookup *>(child->step.get()))
                if (lookup_step->getPreparedJoinStorage())
                    return true;
        }
        return false;
    }();
    if (is_prepared_join_storage)
        return;

    /// A side is "safe" when the rows this join would null-extend on it cannot survive above,
    /// and no function above reads a constant of the side, which stays a constant once the side is not padded.
    const bool left_stream_safe = !left_null_rejected_columns.empty() && !left_reads_constant;
    const bool right_stream_safe = !right_null_rejected_columns.empty() && !right_reads_constant;

    if (kind == JoinKind::Full)
    {
        if (left_stream_safe && right_stream_safe)
            join_operator.kind = JoinKind::Inner;
        else if (left_stream_safe)
            join_operator.kind = JoinKind::Left;
        else if (right_stream_safe)
            join_operator.kind = JoinKind::Right;
    }
    else if (kind == JoinKind::Left && right_stream_safe)
        join_operator.kind = JoinKind::Inner;
    else if (kind == JoinKind::Right && left_stream_safe)
        join_operator.kind = JoinKind::Inner;
}

bool visit(QueryPlan::Node & root)
{
    bool converted = false;
    std::optional<ConstantColumns> constant_columns;
    auto reads_constant = [&](const QueryPlan::Node * child, const NameSet & reads)
    {
        if (reads.empty())
            return false;
        if (!constant_columns)
            constant_columns = collectConstantColumns(root);
        auto it = constant_columns->find(child);
        return it != constant_columns->end() && std::ranges::any_of(reads, [&](const auto & name) { return it->second.contains(name); });
    };

    struct Frame
    {
        QueryPlan::Node * node;
        NameSet null_rejected_columns;
        /// Columns whose representation a `!isDeterministic()` function above reads.
        NameSet representation_read_columns;
    };

    VectorWithMemoryTracking<Frame> stack;
    stack.push_back({&root, {}, {}});

    while (!stack.empty())
    {
        auto frame = std::move(stack.back());
        stack.pop_back();

        auto & node = *frame.node;
        auto & null_rejected_columns = frame.null_rejected_columns;
        auto & representation_read_columns = frame.representation_read_columns;

        if (!node.step || node.children.empty())
            continue;

        if (!node.step->hasOutputHeader())
        {
            for (auto * child : node.children)
                stack.push_back({child, {}, {}});
            continue;
        }

        /// Keep only the names this header carries exactly once.
        UnorderedMapWithMemoryTracking<String, size_t> occurrences;
        for (const auto & column : *node.step->getOutputHeader())
            ++occurrences[column.name];
        std::erase_if(null_rejected_columns, [&](const auto & name) { return occurrences[name] != 1; });

        const auto & step = *node.step;

        if (auto * join = typeid_cast<JoinStepLogical *>(node.step.get()); join && node.children.size() == 2)
        {
            NameSet left_reads;
            NameSet right_reads;
            splitInputsBySide(*join, collectInputs(outputsNamedIn(join->getActionsDAG(), representation_read_columns)), left_reads, right_reads);

            if (isPaste(join->getJoinOperator().kind))
            {
                stack.push_back({node.children[0], {}, std::move(left_reads)});
                stack.push_back({node.children[1], {}, std::move(right_reads)});
                continue;
            }

            auto [left, right] = splitNullRejectedColumnsOnJoin(*join, null_rejected_columns);

            if (join->getJoinOperator().strictness == JoinStrictness::Asof)
                right.clear();

            const auto kind_before = join->getJoinOperator().kind;
            convertJoinKind(
                *join, node, left, right, reads_constant(node.children[0], left_reads), reads_constant(node.children[1], right_reads));

            /// NULLs on a side this join can still null-extend may be introduced here, so a constraint
            /// observed above it is not guaranteed below it. Its padded columns are full above it.
            const auto kind = join->getJoinOperator().kind;
            converted |= kind != kind_before;
            if (kind == JoinKind::Left || kind == JoinKind::Full)
            {
                right.clear();
                right_reads.clear();
            }
            if (kind == JoinKind::Right || kind == JoinKind::Full)
            {
                left.clear();
                left_reads.clear();
            }

            collectNullRejectedColumnsFromJoinConditions(*join, left, right);
            splitInputsBySide(*join, collectRepresentationReadInputs(join->getActionsDAG()), left_reads, right_reads);

            stack.push_back({node.children[0], std::move(left), std::move(left_reads)});
            stack.push_back({node.children[1], std::move(right), std::move(right_reads)});
            continue;
        }

        if (const auto * filter = typeid_cast<const FilterStep *>(&step))
        {
            auto child_reads = remapRepresentationReadColumnsThroughActions(filter->getExpression(), representation_read_columns);
            if (filter->getExpression().hasStatefulFunctions() || dagContainsNonDeterministicFunction(filter->getExpression()))
            {
                stack.push_back({node.children.front(), {}, std::move(child_reads)});
                continue;
            }

            auto child_null_rejected_columns = remapNullRejectedColumnsThroughActions(filter->getExpression(), null_rejected_columns);
            collectNullRejectedColumnsFromFilter(*filter, child_null_rejected_columns);
            stack.push_back({node.children.front(), std::move(child_null_rejected_columns), std::move(child_reads)});
            continue;
        }

        if (const auto * expression = typeid_cast<const ExpressionStep *>(&step))
        {
            auto child_reads = remapRepresentationReadColumnsThroughActions(expression->getExpression(), representation_read_columns);
            if (expression->getExpression().hasStatefulFunctions() || dagContainsNonDeterministicFunction(expression->getExpression()))
            {
                stack.push_back({node.children.front(), {}, std::move(child_reads)});
                continue;
            }

            stack.push_back(
                {node.children.front(),
                 remapNullRejectedColumnsThroughActions(expression->getExpression(), null_rejected_columns),
                 std::move(child_reads)});
            continue;
        }

        auto filterNullRejectedColumnsBy = [&](const Names & allowed)
        {
            NameSet result;
            for (const auto & name : allowed)
                if (null_rejected_columns.contains(name))
                    result.insert(name);
            return result;
        };

        /// The conditions below for propagating null rejected columns to inputs are a mirror
        /// of the conditions in `tryPushDownFilter` in `filterPushDown.cpp`.

        /// Only the grouping keys, because a constraint on them deletes the whole group.
        /// Under `GROUPING SETS` only the keys every set uses, because the others are emitted as NULL.
        auto groupingKeys = [&](const Names & keys, const GroupingSetsParamsList & grouping_sets)
        {
            auto result = filterNullRejectedColumnsBy(keys);
            for (const auto & grouping_set : grouping_sets)
                std::erase_if(result, [&](const auto & name) { return std::ranges::find(grouping_set.used_keys, name) == grouping_set.used_keys.end(); });
            return result;
        };

        if (const auto * aggregating = typeid_cast<const AggregatingStep *>(&step))
        {
            auto keys = aggregating->isGroupByUseNulls() ? NameSet{} : groupingKeys(aggregating->getKeyNames(), aggregating->getGroupingSetsParamsList());
            stack.push_back({node.children.front(), std::move(keys), std::move(representation_read_columns)});
            continue;
        }

        if (const auto * merging_aggregated = typeid_cast<const MergingAggregatedStep *>(&step))
        {
            stack.push_back(
                {node.children.front(),
                 groupingKeys(merging_aggregated->getKeyNames(), merging_aggregated->getGroupingSetsParamsList()),
                 std::move(representation_read_columns)});
            continue;
        }

        /// Only the PARTITION BY columns: dropping a whole partition changes no window value on a surviving row.
        if (const auto * window = typeid_cast<const WindowStep *>(&step))
        {
            Names partition_keys;
            for (const auto & sort_column : window->getWindowDescription().partition_by)
                partition_keys.push_back(sort_column.column_name);
            stack.push_back({node.children.front(), filterNullRejectedColumnsBy(partition_keys), std::move(representation_read_columns)});
            continue;
        }

        /// Only the LIMIT BY keys, and only when the step cannot empty a non-empty group.
        if (const auto * limit_by = typeid_cast<const LimitByStep *>(&step))
        {
            bool can_empty_group = limit_by->getGroupOffset() != 0 || limit_by->getGroupLength() == 0;
            stack.push_back(
                {node.children.front(),
                 can_empty_group ? NameSet{} : filterNullRejectedColumnsBy(limit_by->getColumns()),
                 std::move(representation_read_columns)});
            continue;
        }

        if (typeid_cast<const CreatingSetsStep *>(&step))
        {
            stack.push_back({node.children.front(), std::move(null_rejected_columns), std::move(representation_read_columns)});
            for (size_t i = 1; i < node.children.size(); ++i)
                stack.push_back({node.children[i], {}, {}});
            continue;
        }

        /// Everything but the array-join columns.
        if (const auto * array_join = typeid_cast<const ArrayJoinStep *>(&step))
        {
            for (const auto & name : array_join->getColumns())
                null_rejected_columns.erase(name);
            stack.push_back({node.children.front(), std::move(null_rejected_columns), std::move(representation_read_columns)});
            continue;
        }

        if (const auto * sorting = typeid_cast<const SortingStep *>(&step))
        {
            stack.push_back(
                {node.children.front(), sorting->getLimit() ? NameSet{} : std::move(null_rejected_columns), std::move(representation_read_columns)});
            continue;
        }

        if (const auto * distinct = typeid_cast<const DistinctStep *>(&step))
        {
            stack.push_back(
                {node.children.front(), distinct->getLimitHint() ? NameSet{} : std::move(null_rejected_columns), std::move(representation_read_columns)});
            continue;
        }

        /// Passthrough steps.
        if (typeid_cast<const DelayedCreatingSetsStep *>(&step)
            || typeid_cast<const BuildRuntimeFilterStep *>(&step)
            || typeid_cast<const CreateSetAndFilterOnTheFlyStep *>(&step))
        {
            stack.push_back({node.children.front(), std::move(null_rejected_columns), std::move(representation_read_columns)});
            continue;
        }

        /// Branches match the output by position, so a name carries over only when every branch header
        /// is structurally equal to the output.
        if (const auto * union_step = typeid_cast<const UnionStep *>(&step))
        {
            const auto & union_output = *union_step->getOutputHeader();
            bool all_branches_match = std::ranges::all_of(
                union_step->getInputHeaders(),
                [&](const auto & input_header) { return blocksHaveEqualStructure(*input_header, union_output); });

            for (auto * child : node.children)
                stack.push_back({child, all_branches_match ? null_rejected_columns : NameSet{}, representation_read_columns});
            continue;
        }

        /// Unrecognized step.
        for (auto * child : node.children)
            stack.push_back({child, {}, representation_read_columns});
    }

    return converted;
}

}

bool convertOuterJoinToInnerJoinTransitively(const QueryPlanOptimizationSettings & optimization_settings, QueryPlan::Node & root)
{
    if (!optimization_settings.optimize_plan || !optimization_settings.convert_outer_join_to_inner_join_transitively)
        return false;

    return visit(root);
}

}
