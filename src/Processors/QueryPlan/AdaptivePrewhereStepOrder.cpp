#include <Processors/QueryPlan/AdaptivePrewhereStepOrder.h>

#include <Core/Settings.h>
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
#include <ranges>
#include <span>

namespace DB
{

namespace Setting
{
    extern const SettingsBool adaptive_prewhere_step_order;
    extern const SettingsBool allow_reorder_prewhere_conditions;
}

namespace
{

bool isFunctionNamed(const ActionsDAG::Node * node, std::string_view name)
{
    return node->type == ActionsDAG::ActionType::FUNCTION && node->function_base && node->function_base->getName() == name;
}

/// Whether `node` is a runtime filter key that can't throw: a column, a safe cast of one, or a tuple of those.
bool isSafeKey(const ActionsDAG::Node * node)
{
    node = node->getWithoutAlias();
    if (node->type == ActionsDAG::ActionType::INPUT)
        return true;
    if ((isFunctionNamed(node, "_CAST") || isFunctionNamed(node, "CAST"))
        && canBeSafelyCast(node->children.front()->result_type, node->result_type))
        return isSafeKey(node->children.front());
    return isFunctionNamed(node, "tuple") && std::ranges::all_of(node->children, isSafeKey);
}

/// Whether the condition is a join runtime filter lookup on a key that can't throw, `__applyFilter(filter_id, key)`, alone or inside
/// the `or(..., isNull(key))` that an ANTI join adds. `canRunOnOtherRows` rejects a lookup: `__applyFilter` doesn't say whether it can
/// throw, which counts as it can.
bool isRuntimeFilterLookup(const ActionsDAG::Node * condition)
{
    const auto * node = condition->getWithoutAlias();
    if (isFunctionNamed(node, "or"))
    {
        const ActionsDAG::Node * filter = nullptr;
        for (const auto * child : node->children)
        {
            if (isFunctionNamed(child, "__applyFilter") && !filter)
                filter = child;
            else if (!isFunctionNamed(child, "isNull") || !isSafeKey(child->children.front()))
                return false;
        }
        if (!filter)
            return false;
        node = filter;
    }
    return isFunctionNamed(node, "__applyFilter") && node->children.size() == 2 && node->children.front()->column
        && isSafeKey(node->children.back());
}

/// Whether the condition may run on rows that another condition would have removed: it can't throw, and its result for a row doesn't
/// depend on the other rows of the block.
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

/// The columns `condition` reads.
NameSet getInputColumns(const ActionsDAG::Node * condition)
{
    NameSet columns;
    visitReachableNodes({condition}, [&](const ActionsDAG::Node * reached)
    {
        if (reached->type == ActionsDAG::ActionType::INPUT)
            columns.insert(reached->result_name);
        return VisitResult::Continue;
    });
    return columns;
}

UInt64 getMeasurementKey(std::span<const ActionsDAG::Node * const> conditions)
{
    SipHash hash;
    for (const auto * condition : conditions)
    {
        hash.update(condition->result_name.size());
        hash.update(condition->result_name);
    }
    return hash.get64();
}

/// Whether the condition can move: it may run on other rows, and reads only columns the file reads as stored.
bool isConditionMovable(const ActionsDAG::Node * condition, const NameSet & columns_read_as_stored)
{
    /// An alias of an `and` stays in place: depending on the conditions around it, the split runs it as one step or as steps of its
    /// conjuncts, so its steps and their keys would change with the order.
    if (isFunctionNamed(condition->getWithoutAlias(), "and"))
        return false;
    const bool can_move = isRuntimeFilterLookup(condition) || canRunOnOtherRows(condition);
    return can_move
        && std::ranges::all_of(getInputColumns(condition), [&](const String & column) { return columns_read_as_stored.contains(column); });
}

/// The number of `__applyFilter` calls in `dag`.
size_t countRuntimeFilterLookups(const ActionsDAG & dag)
{
    return static_cast<size_t>(
        std::ranges::count_if(dag.getNodes(), [](const ActionsDAG::Node & node) { return isFunctionNamed(&node, "__applyFilter"); }));
}

/// Splits `prewhere_info` into steps the way `Parquet::Reader::addSteps` does: with the default `ExpressionActionsSettings`. See
/// `tryBuildPrewhereSteps` for `step_conditions` and `step_starts`.
bool splitIntoSteps(
    const PrewhereInfoPtr & prewhere_info,
    PrewhereExprInfo & prewhere,
    VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> & step_conditions,
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> * step_starts = nullptr)
{
    return tryBuildPrewhereSteps(
        prewhere_info, ExpressionActionsSettings{}, prewhere, /*force_short_circuit_execution=*/ false, /*read_ahead_columns=*/ false,
        /*index_read_tasks=*/ nullptr, &step_conditions, step_starts);
}

}

/// Each planned step's first condition starts a step (`starts`), so the split doesn't merge a moved step into a neighbor on the same
/// columns. In `a < 90 AND b < 10 AND a != rowNumberInBlock()`, `a < 90` moved behind `b < 10` would otherwise share a step with
/// `rowNumberInBlock()`, which would then also number the rows `a < 90` removes.
std::optional<PrewhereExprInfo> AdaptivePrewhereStepOrder::splitInOrder(const PrewhereStepOrder & order) const
{
    ActionsDAG::NodeMapping copies;
    const auto prewhere_info_in_order = std::make_shared<PrewhereInfo>(
        split_prewhere_info->prewhere_actions.clone(copies), split_prewhere_info->prewhere_column_name);
    prewhere_info_in_order->need_filter = true;

    /// Adjacent steps can share one condition, an alias of an `and` that the split expanded into them: the planned steps of
    /// `a < b AND (a != b AND b < 10) AS c` are {`a < b`, `c`} and {`c`}. It goes into the conjunction once, and doesn't start the
    /// second of them: the split runs its first conjuncts in the step ahead.
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> starts;
    VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> steps_in_order;
    ActionsDAG::NodeRawConstPtrs conditions_in_order;
    for (const size_t step : order)
    {
        const auto * last_of_step_ahead = conditions_in_order.empty() ? nullptr : conditions_in_order.back();
        auto & conditions = steps_in_order.emplace_back();
        for (const auto * condition : planned_steps[step])
        {
            conditions.push_back(copies.at(condition));
            if (conditions_in_order.empty() || conditions_in_order.back() != conditions.back())
                conditions_in_order.push_back(conditions.back());
        }
        if (conditions.front() != last_of_step_ahead)
            starts.insert(conditions.front());
    }

    auto & dag = prewhere_info_in_order->prewhere_actions;
    const auto & new_root = dag.addFunction(
        createInternalFunctionAndOverloadResolver(), std::move(conditions_in_order), split_prewhere_info->prewhere_column_name);
    dag.addOrReplaceInOutputs(new_root);
    /// Constant folding is off, so that the conditions stay the ones the planned split ran.
    dag.removeUnusedActions(/*allow_remove_inputs=*/ false, /*allow_constant_folding=*/ false);

    PrewhereExprInfo prewhere_in_order;
    VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> split_steps;
    if (!splitIntoSteps(prewhere_info_in_order, prewhere_in_order, split_steps, &starts) || split_steps != steps_in_order)
        return {};
    return prewhere_in_order;
}

AdaptivePrewhereStepOrder::PlanPtr AdaptivePrewhereStepOrder::makePlan(PrewhereExprInfo prewhere, MeasuredSegments segments) const
{
    auto plan = std::make_shared<Plan>();
    plan->prewhere = std::move(prewhere);
    plan->segments = std::move(segments);
    plan->measured_steps.resize(plan->prewhere.steps.size());
    for (size_t i = 0; i < plan->segments.size(); ++i)
    {
        const auto & segment = plan->segments[i];
        for (size_t j = 0; j < segment.order.size(); ++j)
        {
            const size_t step = segment.first_step + j;
            plan->measured_steps[step] = MeasuredStep{
                .measurement_key = getMeasurementKey(planned_steps[segment.first_step + segment.order[j]]),
                .segment_idx = i,
                .first = j == 0,
                .last = j + 1 == segment.order.size(),
                .runtime_filter_lookups = countRuntimeFilterLookups(plan->prewhere.steps[step]->actions->getActionsDAG())};
        }
    }
    return plan;
}

std::shared_ptr<AdaptivePrewhereStepOrder>
AdaptivePrewhereStepOrder::create(const PrewhereInfoPtr & prewhere_info, const Settings & settings)
{
    if (!settings[Setting::adaptive_prewhere_step_order] || !settings[Setting::allow_reorder_prewhere_conditions])
        return nullptr;
    return create(prewhere_info, std::make_shared<PrewhereStepMeasurementStore>());
}

std::shared_ptr<AdaptivePrewhereStepOrder>
AdaptivePrewhereStepOrder::create(const PrewhereInfoPtr & prewhere_info, std::shared_ptr<PrewhereStepMeasurementStore> store)
{
    /// Split the way `Parquet::Reader::addSteps` does: only a PREWHERE that filters, on a copy.
    if (!prewhere_info || !prewhere_info->need_filter)
        return nullptr;
    auto split_prewhere_info
        = std::make_shared<PrewhereInfo>(prewhere_info->prewhere_actions.clone(), prewhere_info->prewhere_column_name);
    split_prewhere_info->need_filter = true;
    PrewhereExprInfo planned_prewhere;
    VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> step_conditions;
    if (!splitIntoSteps(split_prewhere_info, planned_prewhere, step_conditions))
        return nullptr;
    return std::shared_ptr<AdaptivePrewhereStepOrder>(new AdaptivePrewhereStepOrder(
        prewhere_info, std::move(split_prewhere_info), std::move(planned_prewhere), std::move(step_conditions), std::move(store)));
}

AdaptivePrewhereStepOrder::AdaptivePrewhereStepOrder(
    PrewhereInfoPtr read_prewhere_info_,
    PrewhereInfoPtr split_prewhere_info_,
    PrewhereExprInfo planned_prewhere_,
    VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> planned_steps_,
    std::shared_ptr<PrewhereStepMeasurementStore> store_)
    : read_prewhere_info(std::move(read_prewhere_info_))
    , split_prewhere_info(std::move(split_prewhere_info_))
    , planned_prewhere(std::move(planned_prewhere_))
    , planned_steps(std::move(planned_steps_))
    , store(std::move(store_))
{
    chassert(store);
}

/// Holds the lock while it computes, so that files starting together don't each compute the plan.
AdaptivePrewhereStepOrder::PlanPtr AdaptivePrewhereStepOrder::getPlannedPlan(const NameSet & file_columns_read_as_stored)
{
    std::lock_guard lock(mutex);
    if (planned)
        return file_columns_read_as_stored == columns_read_as_stored ? planned : nullptr;
    columns_read_as_stored = file_columns_read_as_stored;

    auto is_movable = [&](const ActionsDAG::NodeRawConstPtrs & conditions)
    {
        return std::ranges::all_of(
            conditions, [&](const ActionsDAG::Node * condition) { return isConditionMovable(condition, file_columns_read_as_stored); });
    };
    auto both_movable = [&](const auto & step, const auto & next) { return is_movable(step) && is_movable(next); };
    MeasuredSegments segments;
    for (const auto run : planned_steps | std::views::chunk_by(both_movable))
    {
        if (run.size() < 2)
            continue;
        const VectorWithMemoryTracking<UInt64> keys(std::from_range, run | std::views::transform(getMeasurementKey));
        segments.push_back(
            {static_cast<size_t>(run.begin() - planned_steps.begin()), &store->getSegment(keys),
             PrewhereStepOrder(std::from_range, std::views::iota(size_t{0}, run.size()))});
    }

    auto segment_steps = [](const MeasuredSegment & segment)
    {
        return fmt::format("[{}]", fmt::join(std::views::iota(segment.first_step, segment.first_step + segment.order.size()), ", "));
    };
    LOG_TRACE(
        getLogger("AdaptivePrewhereStepOrder"),
        "Movable PREWHERE steps among {}: {}",
        planned_steps.size(),
        fmt::join(segments | std::views::transform(segment_steps), ", "));
    planned = makePlan(planned_prewhere, std::move(segments));
    return planned;
}

/// The plan of a new order is made under the lock, so that row subgroups choosing it together don't each make it.
AdaptivePrewhereStepOrder::PlanPtr AdaptivePrewhereStepOrder::choose()
{
    auto segments = planned->segments;
    /// The order of the steps: each segment in the order `store` chooses, the others in place.
    PrewhereStepOrder order(std::from_range, std::views::iota(size_t{0}, planned_steps.size()));
    for (auto & segment : segments)
    {
        segment.order = store->chooseOrder(*segment.store_segment);
        for (size_t j = 0; j < segment.order.size(); ++j)
            order[segment.first_step + j] = segment.first_step + segment.order[j];
    }
    if (std::ranges::is_sorted(order))
        return planned;

    std::lock_guard lock(mutex);
    auto & plan = plans[order];
    if (!plan)
    {
        const auto log = getLogger("AdaptivePrewhereStepOrder");
        auto prewhere_in_order = splitInOrder(order);
        if (prewhere_in_order)
            LOG_TRACE(log, "PREWHERE steps run in the order {}", fmt::join(order, ", "));
        else
            LOG_TRACE(log, "Cannot split the PREWHERE steps in the order {}, running the planned order", fmt::join(order, ", "));
        plan = prewhere_in_order ? makePlan(std::move(*prewhere_in_order), std::move(segments)) : planned;
    }
    return plan;
}

}
