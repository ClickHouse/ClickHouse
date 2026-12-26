#include <Processors/QueryPlan/AdaptivePrewhereStepOrder.h>

#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/Utils.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/logical.h>
#include <Interpreters/ActionsDAGTraversal.h>
#include <Storages/MergeTree/MergeTreeSplitPrewhereIntoReadSteps.h>
#include <Common/CurrentThread.h>
#include <Common/ProfileEvents.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/logger_useful.h>

#include <fmt/ranges.h>

#include <algorithm>
#include <ranges>

namespace ProfileEvents
{
    extern const Event RuntimeFilterBlocksProcessed;
    extern const Event RuntimeFilterBlocksSkipped;
}

namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_reorder_prewhere_conditions;
}

namespace
{

bool isFunctionNamed(const ActionsDAG::Node * node, std::string_view name)
{
    return node->type == ActionsDAG::ActionType::FUNCTION && node->function_base && node->function_base->getName() == name;
}

/// Whether `node` is a runtime filter key that can't throw:
/// - a column;
/// - a safe cast of a key between integers, floats and `String`, `Nullable` or `LowCardinality` ones too. `canBeSafelyCast` alone
///   accepts a cast that throws: it compares `Tuple` elements by position, and `CAST` maps named ones by name;
/// - a tuple of keys.
bool isSafeKey(const ActionsDAG::Node * node)
{
    node = node->getWithoutAlias();
    if (node->type == ActionsDAG::ActionType::INPUT)
        return true;
    auto is_simple = [](const DataTypePtr & type) { return WhichDataType(removeLowCardinalityAndNullable(type)).isSimple(); };
    if ((isFunctionNamed(node, "_CAST") || isFunctionNamed(node, "CAST"))
        && is_simple(node->children.front()->result_type) && is_simple(node->result_type)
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
        return allNodeFunctions(*node, [](const IFunctionBase & function)
        {
            return function.isDeterministicInScopeOfQuery() && !function.isStateful() && !function.hasObservableSideEffects();
        });
    });
}

/// Whether the condition can move: it may run on other rows, and reads only columns the file reads as stored.
bool isConditionMovable(const ActionsDAG::Node * condition, const NameSet & columns_read_as_stored)
{
    return (isRuntimeFilterLookup(condition) || canRunOnOtherRows(condition))
        && allReachableNodes({condition}, [&](const ActionsDAG::Node * node)
        {
            return node->type != ActionsDAG::ActionType::INPUT || columns_read_as_stored.contains(node->result_name);
        });
}

/// The number of `__applyFilter` calls in `dag`.
size_t countRuntimeFilterLookups(const ActionsDAG & dag)
{
    return static_cast<size_t>(
        std::ranges::count_if(dag.getNodes(), [](const ActionsDAG::Node & node) { return isFunctionNamed(&node, "__applyFilter"); }));
}

/// Splits `prewhere_info` into steps the way the reader does. See `tryBuildPrewhereSteps` for `step_conditions` and `step_starts`.
bool splitIntoSteps(
    const PrewhereInfoPtr & prewhere_info,
    const AdaptivePrewhereStepOrder::SplitArguments & split_arguments,
    PrewhereExprInfo & prewhere,
    VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> & step_conditions,
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> * step_starts = nullptr)
{
    return tryBuildPrewhereSteps(
        prewhere_info, split_arguments.actions_settings, prewhere, split_arguments.force_short_circuit_execution,
        split_arguments.read_ahead_columns, /*index_read_tasks=*/ nullptr, &step_conditions, step_starts);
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
    prewhere_info_in_order->remove_prewhere_column = split_prewhere_info->remove_prewhere_column;
    prewhere_info_in_order->need_filter = true;

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> starts;
    VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> steps_in_order;
    ActionsDAG::NodeRawConstPtrs conditions_in_order;
    for (const size_t step : order)
    {
        auto & conditions = steps_in_order.emplace_back();
        for (const auto * condition : planned_steps[step])
            conditions.push_back(copies.at(condition));
        starts.insert(conditions.front());
        conditions_in_order.append_range(conditions);
    }

    auto & dag = prewhere_info_in_order->prewhere_actions;
    const auto & new_root = dag.addFunction(
        createInternalFunctionAndOverloadResolver(), std::move(conditions_in_order), split_prewhere_info->prewhere_column_name);
    dag.addOrReplaceInOutputs(new_root);
    /// Constant folding is off, so that the conditions stay the ones the planned split ran.
    dag.removeUnusedActions(/*allow_remove_inputs=*/ false, /*allow_constant_folding=*/ false);

    PrewhereExprInfo prewhere_in_order;
    VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> split_steps;
    if (!splitIntoSteps(prewhere_info_in_order, split_arguments, prewhere_in_order, split_steps, &starts) || split_steps != steps_in_order)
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
                .planned_step_idx = segment.first_step + segment.order[j],
                .segment_idx = i,
                .first = j == 0,
                .last = j + 1 == segment.order.size(),
                .runtime_filter_lookups = countRuntimeFilterLookups(plan->prewhere.steps[step]->actions->getActionsDAG())};
        }
    }
    return plan;
}

std::shared_ptr<AdaptivePrewhereStepOrder>
AdaptivePrewhereStepOrder::create(const PrewhereInfoPtr & prewhere_info, const Settings & settings, const SplitArguments & split_arguments)
{
    if (!settings[Setting::allow_reorder_prewhere_conditions])
        return nullptr;
    /// Split the way `Parquet::Reader::addSteps` does: only a PREWHERE that filters, on a copy.
    if (!prewhere_info || !prewhere_info->need_filter)
        return nullptr;
    /// The split may run an alias of an `and` as one step or as steps of its conjuncts, depending on the conditions around it.
    auto is_alias_of_and = [](const ActionsDAG::Node & node)
    {
        return node.type == ActionsDAG::ActionType::ALIAS && isFunctionNamed(node.children.front(), "and");
    };
    if (std::ranges::any_of(prewhere_info->prewhere_actions.getNodes(), is_alias_of_and))
        return nullptr;
    auto split_prewhere_info = std::make_shared<PrewhereInfo>(prewhere_info->clone());
    PrewhereExprInfo planned_prewhere;
    VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> step_conditions;
    if (!splitIntoSteps(split_prewhere_info, split_arguments, planned_prewhere, step_conditions))
        return nullptr;
    return std::shared_ptr<AdaptivePrewhereStepOrder>(new AdaptivePrewhereStepOrder(
        std::move(split_prewhere_info), split_arguments, std::move(planned_prewhere), std::move(step_conditions)));
}

AdaptivePrewhereStepOrder::AdaptivePrewhereStepOrder(
    PrewhereInfoPtr split_prewhere_info_,
    SplitArguments split_arguments_,
    PrewhereExprInfo planned_prewhere_,
    VectorWithMemoryTracking<ActionsDAG::NodeRawConstPtrs> planned_steps_)
    : split_prewhere_info(std::move(split_prewhere_info_))
    , split_arguments(std::move(split_arguments_))
    , planned_prewhere(std::move(planned_prewhere_))
    , planned_steps(std::move(planned_steps_))
{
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
        const auto first_step = static_cast<size_t>(run.begin() - planned_steps.begin());
        const size_t segment_idx = store.addSegment(first_step, run.size());
        chassert(segment_idx == segments.size());
        segments.push_back({first_step, PrewhereStepOrder(std::from_range, std::views::iota(size_t{0}, run.size()))});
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
AdaptivePrewhereStepOrder::PlanPtr AdaptivePrewhereStepOrder::choosePlan(PrewhereOrderTrial * trial)
{
    auto segments = planned->segments;
    /// The order of the steps: each segment in the order `store` chooses, the others in place.
    PrewhereStepOrder order(std::from_range, std::views::iota(size_t{0}, planned_steps.size()));
    for (size_t i = 0; i < segments.size(); ++i)
    {
        auto & segment = segments[i];
        segment.order = store.chooseOrder(i, trial);
        for (size_t j = 0; j < segment.order.size(); ++j)
            order[segment.first_step + j] = segment.first_step + segment.order[j];
    }
    /// With a trial held, the planned order is the proposal and the current order another: it runs, and the caller keeps the trial.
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
    /// The split failed and the planned order runs in place of the proposal, so the caller leaves the trial to the next one.
    if (trial && plan == planned)
        trial->reset();
    return plan;
}

UInt64 countRuntimeFilterBlocks()
{
    const auto & events = CurrentThread::getProfileEvents();
    return events[ProfileEvents::RuntimeFilterBlocksProcessed] + events[ProfileEvents::RuntimeFilterBlocksSkipped];
}

void PrewhereSegmentCall::finish(
    PrewhereStepMeasurementStore & store, const AdaptivePrewhereStepOrder::Plan & plan,
    const AdaptivePrewhereStepOrder::MeasuredStep & measured,
    UInt64 granules_in, UInt64 granules_out, UInt64 rows_in, UInt64 rows_out, UInt64 read_ns, UInt64 evaluate_ns)
{
    const bool step_filters_ready = countRuntimeFilterBlocks() - runtime_filter_blocks_at_start == measured.runtime_filter_lookups;
    filters_ready = (measured.first || filters_ready) && step_filters_ready;
    if (!step_filters_ready)
        return;
    PrewhereStepMeasurement step_call;
    step_call.addCall(granules_in, granules_out, rows_in, rows_out, read_ns, evaluate_ns);
    if (measured.first)
        call = {.granules_in = static_cast<Float64>(granules_in), .rows_in = static_cast<Float64>(rows_in)};
    call.ns += static_cast<Float64>(read_ns + evaluate_ns);
    store.add(measured.planned_step_idx, step_call);
    /// The segment's call is added once, with the step that ends the segment for this block: its last step, or a step passing no
    /// row. Added step by step, a `chooseOrder` in between would count the block's rows without its later steps' time.
    if (filters_ready && (measured.last || rows_out == 0))
        store.addSegmentCall(measured.segment_idx, plan.segments.at(measured.segment_idx).order, call);
}

}
