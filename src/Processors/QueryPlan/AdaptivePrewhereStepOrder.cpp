#include <Processors/QueryPlan/AdaptivePrewhereStepOrder.h>

#include <DataTypes/Utils.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/logical.h>
#include <Interpreters/ActionsDAGTraversal.h>
#include <Storages/MergeTree/MergeTreeSplitPrewhereIntoReadSteps.h>
#include <Common/SipHash.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/logger_useful.h>

#include <fmt/ranges.h>

#include <algorithm>
#include <numeric>
#include <ranges>
#include <span>

namespace DB
{

namespace
{

bool isFunctionNamed(const ActionsDAG::Node * node, std::string_view name)
{
    return node->type == ActionsDAG::ActionType::FUNCTION && node->function_base && node->function_base->getName() == name;
}

/// A key that only looks up stored values, so it can't throw: a column, a safe cast of one, or a tuple of those.
bool addKeyColumns(const ActionsDAG::Node * node, NameSet & key_columns)
{
    node = node->getWithoutAlias();
    if (node->type == ActionsDAG::ActionType::INPUT)
    {
        key_columns.insert(node->result_name);
        return true;
    }
    if ((isFunctionNamed(node, "_CAST") || isFunctionNamed(node, "CAST"))
        && canBeSafelyCast(node->children.front()->result_type, node->result_type))
        return addKeyColumns(node->children.front(), key_columns);
    return isFunctionNamed(node, "tuple")
        && std::ranges::all_of(node->children, [&](const auto * child) { return addKeyColumns(child, key_columns); });
}

/// Whether the condition is only a join runtime filter lookup, `__applyFilter(filter_id, key)`, alone or in the `or(..., isNull(key))`
/// an ANTI join adds; adds the columns its key reads to `key_columns`.
bool isRuntimeFilterLookup(const ActionsDAG::Node * condition, NameSet & key_columns)
{
    const auto * node = condition->getWithoutAlias();
    if (isFunctionNamed(node, "or"))
    {
        const ActionsDAG::Node * filter = nullptr;
        for (const auto * child : node->children)
        {
            if (isFunctionNamed(child, "__applyFilter") && !filter)
                filter = child;
            else if (!isFunctionNamed(child, "isNull") || !addKeyColumns(child->children.front(), key_columns))
                return false;
        }
        if (!filter)
            return false;
        node = filter;
    }
    return isFunctionNamed(node, "__applyFilter") && node->children.size() == 2 && node->children.front()->column
        && addKeyColumns(node->children.back(), key_columns);
}

/// Whether the condition may run on any rows: it can't throw, and gives each row the same result whatever rows it sees.
bool canRunOnOtherRows(const ActionsDAG::Node * condition)
{
    return prewhereConditionCannotThrow(condition) && allReachableNodes({condition}, [](const ActionsDAG::Node * node)
    {
        return !isFunctionNamed(node, "__topKFilter") && allNodeFunctions(*node, [](const IFunctionBase & function)
        {
            return function.isDeterministicInScopeOfQuery() && !function.isStateful() && !function.hasObservableSideEffects();
        });
    });
}

/// The columns `roots` read.
NameSet getInputColumns(const ActionsDAG::NodeRawConstPtrs & roots)
{
    NameSet columns;
    visitReachableNodes(roots, [&](const ActionsDAG::Node * reached)
    {
        if (reached->type == ActionsDAG::ActionType::INPUT)
            columns.insert(reached->result_name);
        return VisitResult::Continue;
    });
    return columns;
}

struct PlannedStep : AdaptivePrewhereStepOrder::Step
{
    bool movable = false;
};

/// The steps of the conditions that the split runs as `step_conditions`, a step's conditions adjacent. Steps sharing a condition, an
/// alias of an `and` the split expands, are one.
VectorWithMemoryTracking<PlannedStep> getPlannedSteps(
    size_t num_conditions, const AdaptivePrewhereStepOrder::StepConditions & step_conditions)
{
    VectorWithMemoryTracking<PlannedStep> steps;
    size_t end = 0;
    for (const auto & conditions : step_conditions)
    {
        chassert(
            std::ranges::adjacent_find(conditions, [](size_t condition, size_t next) { return next != condition + 1; }) == conditions.end(),
            fmt::format("Step of conditions {}", fmt::join(conditions, ", ")));
        const size_t first = conditions.front();
        if (first < end)
        {
            chassert(first + 1 == end, fmt::format("Step of conditions from {} after conditions up to {}", first, end));
            steps.back().num_conditions = conditions.back() + 1 - steps.back().condition;
        }
        else
        {
            chassert(first == end, fmt::format("Step of conditions from {} after conditions up to {}", first, end));
            steps.push_back({{.condition = first, .num_conditions = conditions.size()}});
        }
        end = conditions.back() + 1;
    }
    chassert(end == num_conditions, fmt::format("Steps of conditions up to {} of {}", end, num_conditions));
    return steps;
}

UInt64 getMeasurementKeyByConditions(std::span<const ActionsDAG::Node * const> conditions)
{
    SipHash hash;
    for (const auto * condition : conditions)
    {
        hash.update(condition->result_name.size());
        hash.update(condition->result_name.data(), condition->result_name.size());
    }
    hash.update(isDynamicRuntimePrewhereFilter(conditions.front()));
    return hash.get64();
}


/// Whether the condition can move.
bool isConditionMovable(const ActionsDAG::Node * condition, const NameSet & columns_read_as_stored)
{
    /// An alias of an `and` can't move: the split may run it as steps of its conjuncts, of other keys, depending on the steps around.
    if (isFunctionNamed(condition->getWithoutAlias(), "and"))
        return false;
    NameSet columns;
    const bool is_runtime_filter_lookup = isRuntimeFilterLookup(condition, columns);
    const bool can_move = is_runtime_filter_lookup || canRunOnOtherRows(condition);
    if (!is_runtime_filter_lookup)
        columns = getInputColumns({condition});
    return can_move && std::ranges::all_of(columns, [&](const String & column) { return columns_read_as_stored.contains(column); });
}

/// Whether the step of `nodes` can move: each of its conditions can.
bool isStepMovable(std::span<const ActionsDAG::Node * const> nodes, const NameSet & columns_read_as_stored)
{
    return std::ranges::all_of(
        nodes, [&](const ActionsDAG::Node * condition) { return isConditionMovable(condition, columns_read_as_stored); });
}

/// Whether `steps` are the `planned` steps in some order, each of the same conditions.
bool runsPlannedSteps(const AdaptivePrewhereStepOrder::StepConditions & planned, const AdaptivePrewhereStepOrder::StepConditions & steps)
{
    return std::ranges::is_permutation(planned, steps, [](const auto & a, const auto & b) { return std::ranges::is_permutation(a, b); });
}

}

std::optional<AdaptivePrewhereStepOrder> AdaptivePrewhereStepOrder::forConditions(
    const ActionsDAG::NodeRawConstPtrs & conditions,
    const StepConditions & step_conditions,
    const NameSet & columns_read_as_stored,
    std::shared_ptr<PrewhereStepMeasurementStore> store)
{
    auto steps = getPlannedSteps(conditions.size(), step_conditions);
    for (auto & step : steps)
    {
        const auto nodes = std::span(conditions).subspan(step.condition, step.num_conditions);
        step.movable = isStepMovable(nodes, columns_read_as_stored);
        step.measurement_key = getMeasurementKeyByConditions(nodes);
    }

    VectorWithMemoryTracking<MovableSegment> segments;
    for (const auto run : steps | std::views::chunk_by([](const auto & step, const auto & next) { return step.movable && next.movable; }))
        if (run.size() >= 2)
            segments.emplace_back(run.begin(), run.end());

    auto segment_conditions = [](const MovableSegment & segment)
    {
        const size_t end = segment.back().condition + segment.back().num_conditions;
        return fmt::format("[{}]", fmt::join(std::views::iota(segment.front().condition, end), ", "));
    };
    LOG_TRACE(
        getLogger("AdaptivePrewhereStepOrder"),
        "Movable PREWHERE conditions among {}: {}",
        conditions.size(),
        fmt::join(segments | std::views::transform(segment_conditions), ", "));
    if (segments.empty())
        return {};
    VectorWithMemoryTracking<size_t> step_starts;
    for (const auto & step : steps)
        step_starts.push_back(step.condition);
    return AdaptivePrewhereStepOrder(std::move(segments), std::move(step_starts), std::move(store));
}

AdaptivePrewhereStepOrder::AdaptivePrewhereStepOrder(
    VectorWithMemoryTracking<MovableSegment> segments_,
    VectorWithMemoryTracking<size_t> step_starts_,
    std::shared_ptr<PrewhereStepMeasurementStore> store_)
    : segments(std::move(segments_))
    , step_starts(std::move(step_starts_))
    , store(std::move(store_))
{
    chassert(store);
    for (const auto & segment : segments)
        planned_keys.emplace_back(std::from_range, segment | std::views::transform(&Step::measurement_key));
}

AdaptivePrewhereStepOrder::ChosenOrder AdaptivePrewhereStepOrder::chooseOrder(size_t num_conditions) const
{
    VectorWithMemoryTracking<size_t> order(num_conditions);
    std::iota(order.begin(), order.end(), 0);
    MeasurementSegments segment_keys;
    for (size_t i = 0; i < segments.size(); ++i)
    {
        const auto & segment = segments[i];
        const auto segment_order = store->chooseOrder(planned_keys[i]);
        auto position = order.begin() + segment.front().condition;
        auto & keys = segment_keys.emplace_back();
        for (const size_t step : segment_order)
        {
            std::iota(position, position + segment[step].num_conditions, segment[step].condition);
            position += segment[step].num_conditions;
            keys.push_back(segment[step].measurement_key);
        }
    }
    return {std::ranges::is_sorted(order) ? VectorWithMemoryTracking<size_t>{} : order, std::move(segment_keys)};
}

bool AdaptivePrewhereStepOrder::splitInOrder(
    const PrewhereInfoPtr & prewhere_info,
    const ExpressionActionsSettings & actions_settings,
    const ActionsDAG::NodeRawConstPtrs & conditions,
    const VectorWithMemoryTracking<size_t> & order,
    PrewhereExprInfo & prewhere,
    StepConditions & step_conditions) const
{
    ActionsDAG::NodeMapping copies;
    const auto prewhere_info_in_order
        = std::make_shared<PrewhereInfo>(prewhere_info->prewhere_actions.clone(copies), prewhere_info->prewhere_column_name);
    prewhere_info_in_order->remove_prewhere_column = prewhere_info->remove_prewhere_column;
    prewhere_info_in_order->need_filter = prewhere_info->need_filter;

    /// Starting a step at each planned one, the split groups no moved step with a neighbor.
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> starts;
    for (const size_t start : step_starts)
        starts.insert(copies.at(conditions[start]));

    auto & dag = prewhere_info_in_order->prewhere_actions;
    ActionsDAG::NodeRawConstPtrs conditions_in_order;
    for (const size_t condition : order)
        conditions_in_order.push_back(copies.at(conditions[condition]));
    const auto & new_root = dag.addFunction(
        createInternalFunctionAndOverloadResolver(), std::move(conditions_in_order), prewhere_info->prewhere_column_name);
    dag.addOrReplaceInOutputs(new_root);
    /// Without folding, the conditions are the ones the planned split ran.
    dag.removeUnusedActions(/*allow_remove_inputs=*/ false, /*allow_constant_folding=*/ false);

    PrewhereExprInfo prewhere_in_order;
    StepConditions step_conditions_in_order;
    if (!tryBuildPrewhereSteps(
            prewhere_info_in_order,
            actions_settings,
            prewhere_in_order,
            /*force_short_circuit_execution=*/ false,
            /*read_ahead_columns=*/ false,
            /*index_read_tasks=*/ nullptr,
            &step_conditions_in_order,
            &starts))
        return false;
    /// The split gives the conditions by their position in `order`.
    for (auto & step : step_conditions_in_order)
        for (auto & condition : step)
            condition = order[condition];
    if (!runsPlannedSteps(step_conditions, step_conditions_in_order))
        return false;
    prewhere = std::move(prewhere_in_order);
    step_conditions = std::move(step_conditions_in_order);
    return true;
}

std::optional<AdaptivePrewhereStepOrder::MeasuredStep>
AdaptivePrewhereStepOrder::getMeasuredStep(size_t condition, const std::optional<ChosenOrder> & chosen_order) const
{
    for (size_t i = 0; i < segments.size(); ++i)
        for (const auto & step : segments[i])
            if (step.condition <= condition && condition < step.condition + step.num_conditions)
            {
                const auto & keys = chosen_order ? chosen_order->segment_keys[i] : planned_keys[i];
                return MeasuredStep{step.measurement_key, keys, keys.front() == step.measurement_key};
            }
    return {};
}

}
