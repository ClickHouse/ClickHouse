#include <Common/ThreadStatus.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Optimizer.h>
#include <Processors/QueryPlan/Optimizations/Cascades/OptimizerContext.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Task.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Group.h>
#include <Processors/QueryPlan/Optimizations/Cascades/GroupExpression.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Rule.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Statistics.h>
#include <Processors/QueryPlan/Optimizations/Cascades/ImplementationStrategy.h>
#include <Processors/QueryPlan/Optimizations/Cascades/PlanChoices.h>
#include <Processors/QueryPlan/Optimizations/Cascades/PlanShape.h>
#include <Processors/QueryPlan/Optimizations/Cascades/PlanShapeMatcher.h>
#include <Processors/QueryPlan/Optimizations/Cascades/StatisticsBundle.h>
#include <Common/ProfileEvents.h>
#include <Processors/QueryPlan/CommonSubplanReferenceStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/Context.h>
#include <Interpreters/Context_fwd.h>
#include <QueryPipeline/DistributedPlanExecutor.h>
#include <Processors/QueryPlan/Optimizations/Cascades/CascadesParams.h>
#include <Processors/QueryPlan/Optimizations/Cascades/OptimizerDefaults.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <IO/WriteBufferFromString.h>
#include <fmt/format.h>
#include <algorithm>
#include <exception>
#include <memory>
#include <optional>
#include <unordered_set>
#include <utility>
#include <vector>

namespace ProfileEvents
{
    extern const Event CascadesPlansPinned;
    extern const Event CascadesPlansNotPinned;
    extern const Event CascadesImportedStatisticsApplied;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INVALID_SETTING_VALUE;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace QueryPlanOptimizations
{
    bool keyTypeBreaksHashSharding(const IDataType & type);
}

/// The partition keys of a partitioned sort as stream-disjointness columns, or empty when
/// the split cannot be reproduced safely: the keys must be a prefix of the sort (so a
/// rebuilt sort can split by them), be columns of the sort's input, and hash in agreement
/// with `compareAt` (floats, `JSON`, `Dynamic` hash `-0.` and `0.` differently while they
/// compare equal, so a hash split would tear one group apart).
static DistributionColumns streamSplitColumns(const SortingStep & sorting_step)
{
    const auto & partition_by = sorting_step.getPartitionByDescription();
    const auto & sort_description = sorting_step.getSortDescription();
    if (sort_description.size() < partition_by.size()
        || !std::equal(partition_by.begin(), partition_by.end(), sort_description.begin()))
        return {};

    const auto & input_header = sorting_step.getInputHeaders().front();
    DistributionColumns columns;
    for (const auto & partition_column : partition_by)
    {
        if (!input_header->has(partition_column.column_name)
            || QueryPlanOptimizations::keyTypeBreaksHashSharding(*input_header->getByName(partition_column.column_name).type))
            return {};
        columns.push_back(NameSet{partition_column.column_name});
    }
    return columns;
}

static String dumpQueryPlanShort(const QueryPlan & query_plan)
{
    WriteBufferFromOwnString out;
    query_plan.explainPlan(out, {.estimates = true});
    return out.str();
}

static ContextPtr getQueryContextOrThrow()
{
    auto query_context = CurrentThread::get().tryGetQueryContext();
    if (!query_context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No query context available");
    return query_context;
}

/// Statistics come from a query-parameter hint when present, otherwise they are empty.
/// Reading them from real table statistics is not implemented yet.
static OptimizerStatisticsPtr createOptimizerStatistics(const ContextPtr & query_context)
{
    if (query_context->getQueryParameters().contains(CascadesParams::STAT_HINTS))
        return createStatisticsFromHint(query_context->getQueryParameters().at(CascadesParams::STAT_HINTS));
    return createEmptyStatistics();
}

/// Collects what the search needs: the cluster size (the query is rejected when it is
/// unknown), the cost model, and the query settings the rules honor.
static OptimizerContext buildContext(const ContextPtr & query_context, const QueryPlanOptimizationSettings & optimization_settings)
{
    OptimizerContext context;

    /// Seed the sort settings from the query so any sort added by `SortingEnforcer` keeps the query's
    /// size limits and spill thresholds instead of arbitrary defaults.
    context.sort_settings = SortingStep::Settings(query_context->getSettingsRef());

    /// Parameter takes priority (for testing or to limit parallelism); otherwise use the same worker
    /// source as the distributed executor.
    context.cluster_node_count = getCascadesClusterNodeCountParam(query_context);
    if (context.cluster_node_count == 0)
        context.cluster_node_count = getCascadesPlanningNodeCount(query_context);
    /// Reject rather than silently plan for one node, which would skip every distributed alternative.
    if (context.cluster_node_count == 0)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "make_distributed_plan with enable_cascades_optimizer cannot determine how many nodes will "
            "run the query. Configure a stateless worker cluster, or set `distributed_plan_workers_num` "
            "(also required for `distributed_plan_execute_locally` without a configured cluster).");
    /// The count sizes the read buckets and the exchange fan-out, so the read-bucket ceiling bounds it
    /// too: above it a plan would scatter to more destinations than a bucketed read may have.
    if (context.cluster_node_count > ReadFromMergeTree::max_distributed_read_buckets)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
            "make_distributed_plan with enable_cascades_optimizer cannot plan for {} nodes, the maximum "
            "is {}.", context.cluster_node_count, ReadFromMergeTree::max_distributed_read_buckets);

    /// If the cost-config override is set but invalid, let the error propagate instead of silently
    /// using the defaults, so a query that set it does not get a different cost model than it asked for.
    if (query_context->getQueryParameters().contains(CascadesParams::COST_CONFIG))
        context.cost_config = parseCostConfig(query_context->getQueryParameters().at(CascadesParams::COST_CONFIG));

    context.distributed_plan_execute_locally = optimization_settings.distributed_plan_execute_locally;
    context.distributed_aggregation_memory_efficient = optimization_settings.distributed_aggregation_memory_efficient;
    context.distributed_plan_force_shuffle_aggregation = optimization_settings.distributed_plan_force_shuffle_aggregation;
    context.distributed_plan_partial_aggregation_before_shuffle = optimization_settings.distributed_plan_partial_aggregation_before_shuffle;
    context.cascades_aggregation_pushdown = optimization_settings.cascades_aggregation_pushdown;
    context.cascades_distinct_aggregation_split = optimization_settings.cascades_distinct_aggregation_split;
    context.exact_rows_before_limit = optimization_settings.exact_rows_before_limit;
    context.plan_is_given = optimization_settings.plan_shape != nullptr;

    return context;
}

CascadesOptimizer::CascadesOptimizer(QueryPlan & query_plan_, const QueryPlanOptimizationSettings & optimization_settings_)
    : query_plan(query_plan_)
    , optimization_settings(optimization_settings_)
    , statistics(createOptimizerStatistics(getQueryContextOrThrow()))
    , cost_estimator(memo)
    , statistics_derivation(memo, *statistics)
{
    memo.setContext(buildContext(getQueryContextOrThrow(), optimization_settings));

    const auto & query_parameters = getQueryContextOrThrow()->getQueryParameters();
    if (auto it = query_parameters.find(CascadesParams::STATISTICS); it != query_parameters.end())
    {
        const auto scope = query_parameters.find(CascadesParams::STATISTICS_SCOPE);
        imported_statistics = parseImportedStatistics(it->second);
        imported_statistics->only_leaves = scope != query_parameters.end() && importsOnlyLeaves(scope->second);
        group_identities.emplace(memo, optimization_settings.query_folded_constants.get());
        statistics_derivation.setImportedStatistics(*imported_statistics, *group_identities);
    }

    addRule(createJoinCommutativity());
    addRule(createHashJoinImplementation());
    addRule(createDefaultImplementation());
    addRule(createDistributionPassthrough());
    addRule(createUnionImplementation());
    addRule(createTwoStageAggregationTransformation());
    /// Registered conditionally: the rule can never apply when the setting is off,
    /// and the optimizer is built per query, so the gate belongs here.
    /// `distributed_plan_force_shuffle_aggregation` does not disable the whole rule: it forbids
    /// only the partial + merge split (variant A), which the rule skips itself.
    if (memo.getContext().cascades_aggregation_pushdown)
        addRule(createAggregationPushdown());
    if (memo.getContext().cascades_distinct_aggregation_split)
        addRule(createDistinctAggregationSplit());
    addRule(createAggregationImplementation());
    addRule(createDistinctImplementation());
    addRule(createMergingAggregationImplementation());
    addRule(createLocalReadImplementation());
    addRule(createParallelReadImplementation());
    addRule(createReplicatedReadImplementation());
    addRule(createReplicatedSubplanImplementation());
    addRule(createTopNImplementation());
    addRule(createTwoStageTopN());
    addRule(createWindowImplementation());
    addEnforcerRule(createDistributionEnforcer());
    addEnforcerRule(createSortingEnforcer());
}

void CascadesOptimizer::addRule(OptimizationRulePtr rule)
{
    if (rule->isTransformation())
        transformation_rules.push_back(std::move(rule));
    else
        implementation_rules.push_back(std::move(rule));
}

void CascadesOptimizer::addEnforcerRule(OptimizationRulePtr rule)
{
    enforcer_rules.push_back(std::move(rule));
}

std::pair<GroupId, ExpressionProperties> CascadesOptimizer::addGroup(QueryPlan::Node & node)
{
    /// `CommonSubplanReferenceStep` must be resolved before the Cascades optimizer runs.
    /// TODO: it could instead be resolved here by mapping the target node to its group.
    const auto * subplan_reference = typeid_cast<const CommonSubplanReferenceStep *>(node.step.get());
    if (subplan_reference)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected CommonSubplanReferenceStep, it should be already resolved");

    /// Strip a limit-less SortingStep::Full - pure sorting is a physical property, not a logical
    /// one.  Return the child's GroupId along with the sorting as required properties, so the
    /// caller can attach them to the input link of the parent group expression.
    /// A SortingStep with a limit is a top-N (row-reducing) operator, so it is kept as an
    /// operator instead; the limit is owned by that operator, never by the sorting property.
    const auto * sorting_step = typeid_cast<const SortingStep *>(node.step.get());
    if (sorting_step && sorting_step->getType() == SortingStep::Type::Full && sorting_step->getLimit() == 0)
    {
        chassert(node.children.size() == 1);
        auto [child_group_id, _] = addGroup(*node.children.front());
        ExpressionProperties stripped_props;
        stripped_props.sorting = sorting_step->getSortDescription();
        stripped_props.sorting_for_window = sorting_step->isWindowSorting();
        /// The stream layout the sort produced is part of the requirement: a plain sort
        /// merges each node's streams into one, a partitioned sort (the planner builds them
        /// for windows) keeps streams disjoint on the partition keys. A partitioned sort
        /// whose keys cannot split safely demands one stream, which keeps every group whole.
        DistributionColumns disjoint_columns;
        if (sorting_step->hasPartitions())
            disjoint_columns = streamSplitColumns(*sorting_step);
        if (!disjoint_columns.empty())
            stripped_props.setDisjointStreams(std::move(disjoint_columns));
        else
            stripped_props.stream_layout = StreamLayout::Single;
        return {child_group_id, stripped_props};
    }

    std::optional<ExpressionStatistics> prepopulated_statistics = estimateStatistics(node);

    auto group_expression = std::make_shared<GroupExpression>(std::move(node.step));
    auto group_id = memo.addGroup(group_expression);
    for (auto * child_node : node.children)
    {
        auto [input_group_id, pending_props] = addGroup(*child_node);
        group_expression->inputs.push_back({input_group_id, pending_props});
    }

    /// Set statistics on the group (shared by all expressions in the group)
    auto group = memo.getGroup(group_id);
    group->statistics = std::move(prepopulated_statistics);
    /// A read and a filter over a read get their statistics here, before any derivation, so the import applies
    /// here too.
    statistics_derivation.tryImportStatistics(group_id, /*from_storage=*/ group->statistics.has_value() || node.children.empty());

    return {group_id, {}};
}

void CascadesOptimizer::pushTask(OptimizationTaskPtr task)
{
    tasks.push(std::move(task));
}

GroupPtr CascadesOptimizer::getGroup(GroupId group_id)
{
    return memo.getGroup(group_id);
}

void CascadesOptimizer::costAndUpdateBest(GroupExpressionPtr expression)
{
    const auto & cost_config = memo.getContext().cost_config;
    auto group = memo.getGroup(expression->group_id);
    auto cost = cost_estimator.estimateCost(expression);

    /// Leave the expression uncosted: plan extraction must never walk into a subtree
    /// that has no implementation for one of its inputs.
    if (!cost.buildable)
    {
        LOG_TEST(log, "Expression '{}' in group #{} has an unsatisfiable input, not a best-plan candidate",
            expression->getDescription(), expression->group_id);
        return;
    }

    expression->cost = cost;
    LOG_TEST(log, "group #{} expression '{}' cost {}",
        expression->group_id, expression->getDescription(), cost.subtree_cost.total(cost_config));
    group->updateBestImplementation(expression, cost_config);
}

void CascadesOptimizer::deriveStatistics(GroupId group_id)
{
    statistics_derivation.deriveStatistics(group_id);
}

bool CascadesOptimizer::tryUpdateBestPlanDirectly(GroupExpressionPtr expression)
{
    const auto & cost_config = memo.getContext().cost_config;

    /// Check if all inputs are fully optimized (all stages complete) and have
    /// a satisfying implementation.  A group can be fully done with no best if
    /// no rule could produce the required distribution (e.g. `ReadFromSystemOne`
    /// at {N nodes}) - the expression is skipped.
    for (const auto & input : expression->inputs)
    {
        auto child_group = getGroup(input.group_id);
        if (!child_group->isFullyDoneFor(input.required_properties))
            return false;
        if (!child_group->getBestImplementation(input.required_properties, cost_config).expression)
        {
            LOG_TEST(log, "Skipping unsatisfiable expression '{}' in group #{}: "
                "input group #{} has no implementation for {}",
                expression->getDescription(), expression->group_id,
                input.group_id, input.required_properties.dump());
            return true;  /// Unsatisfiable input - nothing to cost
        }
    }

    /// All inputs ready - compute cost directly, bypassing the `OptimizeInputsTask` chain.
    deriveStatistics(expression->group_id);
    costAndUpdateBest(expression);
    return true;
}

void CascadesOptimizer::scheduleCosting(GroupExpressionPtr expression)
{
    if (!tryUpdateBestPlanDirectly(expression))
        pushTask(std::make_unique<OptimizeInputsTask>(expression, 0));
}

void CascadesOptimizer::runTasks()
{
    for (; !tasks.empty() && executed_tasks_count < executed_tasks_limit; ++executed_tasks_count)
    {
        auto task = std::move(tasks.top());
        tasks.pop();
        task->execute(*this);
    }
}

void CascadesOptimizer::throwIfTasksLeft(const String & what) const
{
    if (!tasks.empty())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Cascades optimizer did not finish within the task budget of {} tasks "
            "({}, {} groups in memo, {} tasks left, next: {}). "
            "The distributed Cascades optimizer is experimental; set enable_cascades_optimizer = 0 "
            "or simplify the query.",
            executed_tasks_limit, what, memo.getGroupCount(), tasks.size(), tasks.top()->describe());
}

void CascadesOptimizer::enforceOverSource(
    GroupId group_id, const ExpressionProperties & required_properties, const ExpressionProperties & source_properties)
{
    pushTask(std::make_unique<OptimizeGroupTask>(group_id, source_properties));
    runTasks();

    /// Copy the list because the enforcer rules add physical expressions to the group.
    const auto physical_expressions = memo.getGroup(group_id)->physical_expressions;
    for (const auto & expression : physical_expressions)
    {
        if (required_properties.isSatisfiedBy(expression->properties))
            continue;

        for (const auto & enforcer : enforcer_rules)
        {
            if (!enforcer->checkPattern(expression, required_properties, memo))
                continue;
            for (const auto & new_expression : enforcer->apply(expression, required_properties, memo))
            {
                LOG_TEST(log, "Enforcer '{}' on group #{} expression '{}' -> '{}', made again for {}",
                    enforcer->getName(), group_id, expression->getDescription(), new_expression->getDescription(), required_properties.dump());
                scheduleCosting(new_expression);
            }
        }
    }
    runTasks();

    throwIfTasksLeft(fmt::format("group #{}, required properties {}", group_id, required_properties.dump()));
}

void CascadesOptimizer::optimize()
{
    if (optimize_was_called)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "CascadesOptimizer::optimize called twice; the memo and the task stack belong to one run, construct a new optimizer instead");
    optimize_was_called = true;

    Stopwatch optimizer_timer;
    auto query_context = getQueryContextOrThrow();

    LOG_TRACE(log, "Cost config: {}, cluster node count: {}",
        memo.getContext().cost_config.dump(), memo.getContext().cluster_node_count);

    LOG_TEST(log, "Initial query plan:\n{}", dumpQueryPlanShort(query_plan));

    auto [root_group_id, root_required_properties] = addGroup(*query_plan.getRootNode());

    LOG_TEST(log, "Initial memo:\n{}", memo.dump());

    pushTask(std::make_unique<OptimizeGroupTask>(root_group_id, root_required_properties));

    executed_tasks_limit = getCascadesTaskLimitParam(query_context, CascadesDefaults::DEFAULT_TASK_LIMIT);
    runTasks();

    LOG_TEST(log, "Executed {} tasks, Memo after:\n{}", executed_tasks_count, memo.dump());

    /// Fail closed if the search did not finish within the task budget: building a plan from a
    /// partial memo can yield a non-minimal plan or a confusing failure deep inside buildBestPlan.
    /// Surface a clear error instead and point at the knob to raise the limit.
    throwIfTasksLeft(fmt::format("root group #{}, required properties {}", root_group_id, root_required_properties.dump()));

    auto best_plan = buildBestPlan(root_group_id, root_required_properties);
    if (imported_statistics)
    {
        ProfileEvents::increment(ProfileEvents::CascadesImportedStatisticsApplied, statistics_derivation.getImportedGroups().size());
        LOG_DEBUG(log, "Imported statistics for {} of {} memo groups", statistics_derivation.getImportedGroups().size(), memo.getGroupCount());
    }

    LOG_TEST(log, "Optimized plan:\n{}", dumpQueryPlanShort(*best_plan));

    /// Update the original plan in-place because there might be references to the root node of the original plan
    query_plan.replaceNodeWithPlan(query_plan.getRootNode(), std::move(*best_plan));

    LOG_TRACE(log, "Optimization took {} ms", optimizer_timer.elapsedMilliseconds());
}

/// Drop unused columns and reorder columns between steps if needed
static void addConvertingExpression(QueryPlan & plan, const SharedHeader & expected_header)
{
    if (!blocksHaveEqualStructure(*plan.getCurrentHeader(), *expected_header))
    {
        auto actions_dag = ActionsDAG::makeConvertingActions(
                plan.getCurrentHeader()->getColumnsWithTypeAndName(),
                expected_header->getColumnsWithTypeAndName(),
                ActionsDAG::MatchColumnsMode::Name,
                nullptr);
        auto converting_step = std::make_unique<ExpressionStep>(plan.getCurrentHeader(), std::move(actions_dag));
        converting_step->setStepDescription("Convert column list");
        plan.addStep(std::move(converting_step));
    }
}

/// Clone the shared immutable plan_step and apply the strategy-based description.
/// Join and replicated-subplan strategies share the logical step, so the description is
/// formatted here. Other strategies (aggregation, read) set descriptions during rule
/// application.
static QueryPlanStepPtr cloneStepForBestPlan(const GroupExpression & expression)
{
    auto step = expression.getQueryPlanStep()->clone();
    if (dynamic_cast<const IJoinStrategy *>(expression.strategy.get()) != nullptr
        || dynamic_cast<const ReplicatedSubplanStrategy *>(expression.strategy.get()) != nullptr)
    {
        const auto & suffix = expression.description_suffix;
        const auto & original = expression.getQueryPlanStep()->getStepDescription();
        if (suffix.empty())
            step->setStepDescription(fmt::format("{} {}", expression.strategy->getName(), original), 200);
        else
            step->setStepDescription(fmt::format("{} {} {}", expression.strategy->getName(), suffix, original), 200);
    }
    return step;
}

/// Puts a `LimitStep` above the per-node sort of a two-stage top-N when that sort is the root of the plan.
/// The step makes the limit of each node explicit in the plan, so the part of the plan for a node has the same
/// `Limit` over `Sorting` form as `ORDER BY ... LIMIT` on one node. It changes no rows and has the estimate of the sort.
static void addLocalTopNLimitAbovePartialSort(QueryPlan & plan)
{
    const auto * sorting_step = typeid_cast<const SortingStep *>(plan.getRootNode()->step.get());
    if (!sorting_step || !sorting_step->isPartialTopN())
        return;

    const auto sort_estimation = plan.getRootNode()->cost_estimation;
    auto limit_step = std::make_unique<LimitStep>(plan.getCurrentHeader(), sorting_step->getLimit(), /*offset_=*/ 0);
    limit_step->setStepDescription("local top-N");
    plan.addStep(std::move(limit_step));
    plan.getRootNode()->cost_estimation = sort_estimation;
}

QueryPlanPtr CascadesOptimizer::buildBestPlan(GroupId subtree_root_group_id, const ExpressionProperties & required_properties)
{
    const auto & cost_config = memo.getContext().cost_config;

    /// Single-input expressions on the current DFS path. An enforcer is not an answer to its own
    /// input, but enforcers of one group can lead to each other through different required
    /// properties (a gather from N nodes, a scatter from one node). Their costs prevent such a
    /// cycle only while an exchange costs more than nothing, so the path excludes it by construction.
    /// Path-local: added when a frame is pushed, removed when popped, so the same expression
    /// can still be reused in an independent sibling branch.
    UnorderedSetWithMemoryTracking<GroupExpression *> active_path;

    /// Pins and the choices report (`PlanChoices.h`). Without them nothing below is computed.
    const auto query_context = getQueryContextOrThrow();
    const auto & query_parameters = query_context->getQueryParameters();
    const UInt64 report_level = optimization_settings.cascades_choices_report ? optimization_settings.cascades_choices_level : 0;
    const bool has_pins_parameter = query_parameters.contains(CascadesParams::CHOOSE);
    const DecisionKey root_key{subtree_root_group_id, required_properties};
    std::optional<PlanPins> pins;
    /// The plan of a plan document: the choices come from the document, not from the costs. This can add exchanges to
    /// the memo, so it runs before the keys get their labels.
    if (optimization_settings.plan_shape)
    {
        if (has_pins_parameter)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A plan document cannot be used with the pins of the optimizer's choices");
        pins = pinPlanShape(*this, *optimization_settings.plan_shape, root_key);
        LOG_DEBUG(log, "Cascades plan of a plan document has {} choices", pins->alternative_of_key.size());
    }
    std::optional<DecisionLabels> labels;
    Fingerprints * fingerprints = nullptr;
    String plan_fingerprint;
    if (report_level > 0 || has_pins_parameter)
    {
        labels.emplace(memo, root_key);
        if (!group_identities)
            group_identities.emplace(memo, optimization_settings.query_folded_constants.get());
        fingerprints = &*group_identities;
        plan_fingerprint = fingerprints->ofPlan(subtree_root_group_id);
    }
    if (has_pins_parameter)
    {
        pins = parsePlanPins(query_parameters.at(CascadesParams::CHOOSE), memo, *labels, *fingerprints, plan_fingerprint);
        if (pins)
        {
            ProfileEvents::increment(ProfileEvents::CascadesPlansPinned);
            LOG_DEBUG(log, "Cascades plan with the fingerprint {} has {} pins", plan_fingerprint, pins->alternative_of_key.size());
        }
        else
        {
            ProfileEvents::increment(ProfileEvents::CascadesPlansNotPinned);
            LOG_DEBUG(log, "Cascades plan with the fingerprint {} has no pins in the pins parameter", plan_fingerprint);
        }
    }
    const bool pins_active = pins.has_value();
    /// With the pins parameter, the trace log has the close calls of every plan of the query, also of the plans that
    /// `EXPLAIN cascades_choices` does not show (an `IN` subquery): their labels are needed to pin them.
    const bool log_close_calls = has_pins_parameter
        && ((currentThreadHasGroup() && currentThreadLogsLevel() >= LogsLevel::trace) || log->is(Poco::Message::PRIO_TRACE));
    const bool record_nodes = report_level > 0 || log_close_calls;
    VectorWithMemoryTracking<ExtractedNode> extracted_nodes;

    auto label_of = [&](const DecisionKey & key)
    {
        auto label = labels ? labels->find(key) : std::nullopt;
        return label ? DecisionLabels::format(*label, fingerprints->ofKey(key))
                     : fmt::format("group #{} {}", key.group_id, key.required_properties.dump());
    };

    /// Select the pinned alternative of a key, or the cheapest implementation that is not on the current path.
    /// Returns null when there is none, so that the root and the children can report it differently.
    auto select = [&](const DecisionKey & key) -> std::pair<GroupExpressionPtr, bool>
    {
        if (pins_active)
        {
            auto it = pins->alternative_of_key.find(key);
            if (it != pins->alternative_of_key.end())
            {
                if (active_path.contains(it->second.get()))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "The pins form a cycle: the pinned alternative '{}' of {} is already on the plan above it",
                        getChoiceName(*it->second), label_of(key));
                if (pins->used_keys.insert(key).second)
                {
                    const auto best = memo.getGroup(key.group_id)->getBestImplementation(key.required_properties, cost_config, active_path);
                    LOG_DEBUG(log, "Pin {}: '{}', the search chose '{}'", pins->label_of_key.at(key), getChoiceName(*it->second),
                        best.expression ? getChoiceName(*best.expression) : String("nothing"));
                }
                return {it->second, true};
            }
        }
        return {memo.getGroup(key.group_id)->getBestImplementation(key.required_properties, cost_config, active_path).expression, false};
    };

    /// Select the implementation of an input.
    auto select_best = [&](GroupId group_id, const ExpressionProperties & props) -> std::pair<GroupExpressionPtr, bool>
    {
        auto selected = select(DecisionKey{group_id, props});
        if (!selected.first)
        {
            if (pins_active)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The pinned plan cannot be completed: {} has no implementation that is not already on the plan above it",
                    label_of(DecisionKey{group_id, props}));
            auto group = memo.getGroup(group_id);
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Cascades optimizer: no acyclic implementation found for group #{} satisfying required properties {}.\n"
                "Group state:\n{}",
                group_id, props.dump(), group->dump(cost_config));
        }
        return selected;
    };

    /// DFS stack frame - one per expression (leaf, single-input, or multi-input).
    struct Frame
    {
        GroupId group_id;
        GroupExpressionPtr expression;
        size_t next_child = 0;
        QueryPlanPtrs child_plans;
        bool on_active_path = false;  /// whether this frame's expression was added to `active_path`
        Float64 inputs_cost = 0;      /// The sum of the subtree costs of the selected inputs.
        size_t extracted_node = 0;    /// The position in `extracted_nodes` when the report is built.
    };

    VectorWithMemoryTracking<Frame> stack;
    QueryPlanPtr result;

    /// Push a frame for `expression`, recording it on the active path if it is single-input.
    auto push_frame = [&](GroupId group_id, const ExpressionProperties & props, GroupExpressionPtr expression, bool pinned)
    {
        const bool on_active_path = expression->inputs.size() == 1;
        if (on_active_path)
            active_path.insert(expression.get());
        if (record_nodes)
            extracted_nodes.push_back({stack.size(), DecisionKey{group_id, props}, expression, pinned, 0});
        const size_t extracted_node = record_nodes ? extracted_nodes.size() - 1 : 0;
        stack.push_back({group_id, std::move(expression), 0, {}, on_active_path, 0, extracted_node});
    };

    /// No implementation at the root means no distributable plan exists for this query
    /// (e.g. an operator that only runs on one node under a multi-node requirement).
    /// Deeper selection failures stay logical errors: a recorded best implementation
    /// guarantees its inputs are satisfiable.
    {
        auto [root_best, pinned] = select(root_key);
        if (!root_best)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "make_distributed_plan cannot distribute this query: no plan satisfies {} at the root. "
                "The distributed Cascades optimizer is experimental; disable enable_cascades_optimizer "
                "or simplify the query.",
                required_properties.dump());
        push_frame(subtree_root_group_id, required_properties, std::move(root_best), pinned);
    }

    while (!stack.empty())
    {
        auto & frame = stack.back();

        /// Traverse children first (pre-order push).
        if (frame.next_child < frame.expression->inputs.size())
        {
            const auto & input = frame.expression->inputs[frame.next_child];
            ++frame.next_child;
            auto [child, pinned] = select_best(input.group_id, input.required_properties);
            push_frame(input.group_id, input.required_properties, std::move(child), pinned);
            continue;
        }

        /// All children processed - build this node's plan (post-order).
        if (frame.expression->inputs.empty())
        {
            result = std::make_unique<QueryPlan>();
            result->addStep(cloneStepForBestPlan(*frame.expression));
        }
        else if (frame.expression->inputs.size() == 1)
        {
            result = std::move(frame.child_plans[0]);
            auto step = cloneStepForBestPlan(*frame.expression);
            addConvertingExpression(*result, step->getInputHeaders().at(0));
            result->addStep(std::move(step));
        }
        else
        {
            auto step = cloneStepForBestPlan(*frame.expression);
            for (size_t i = 0; i < frame.child_plans.size(); ++i)
                addConvertingExpression(*frame.child_plans[i], step->getInputHeaders().at(i));
            result = std::make_unique<QueryPlan>();
            result->unitePlans(std::move(step), std::move(frame.child_plans));
        }

        /// The search costed this expression with the inputs it chose. With pins the inputs can be others, so the
        /// subtree cost is the expression's own cost plus the costs of the inputs selected here. The own cost of
        /// some operators depends on the physical rows of the input (a sorted gather, a partial top-N); it keeps
        /// the value of the input the search chose.
        const Float64 subtree_cost = pins_active
            ? frame.expression->cost->cost.total(cost_config) + frame.inputs_cost
            : frame.expression->cost->subtree_cost.total(cost_config);
        if (record_nodes)
            extracted_nodes[frame.extracted_node].subtree_cost = subtree_cost;

        result->getRootNode()->cost_estimation = CostEstimationInfo
            {
                .cost = subtree_cost,
                .rows = memo.getGroup(frame.group_id)->statistics->estimated_row_count
            };
        addLocalTopNLimitAbovePartialSort(*result);
        LOG_TEST(getLogger("buildBestPlan"), "Plan for group #{}:\n{}", frame.group_id, dumpQueryPlanShort(*result));

        if (frame.on_active_path)
            active_path.erase(frame.expression.get());

        stack.pop_back();

        if (!stack.empty())
        {
            stack.back().child_plans.push_back(std::move(result));
            stack.back().inputs_cost += subtree_cost;
        }
    }

    if (pins_active)
        for (const auto & [key, alternative] : pins->alternative_of_key)
            if (!pins->used_keys.contains(key))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The pin of {} ('{}') was not used: the pinned plan does not reach this key", pins->label_of_key.at(key),
                    getChoiceName(*alternative));

    if (log_close_calls)
    {
        String close_calls = formatCloseCalls(memo, cost_config, *labels, *fingerprints, extracted_nodes);
        while (!close_calls.empty() && close_calls.back() == '\n')
            close_calls.pop_back();
        LOG_TRACE(log, "Cascades plan with the fingerprint {}, planned for {} nodes, close calls:\n{}", plan_fingerprint,
            memo.getContext().cluster_node_count, close_calls.empty() ? String("none") : close_calls);
    }

    if (report_level > 0)
    {
        auto & report = *optimization_settings.cascades_choices_report;
        ++report.plans;
        const String plan_label = fmt::format("P{}.{}", report.plans, plan_fingerprint);
        if (!report.text.empty())
            report.text += "\n";
        if (report_level >= 3)
        {
            report.text += formatStatisticsBundle(
                memo, *fingerprints, plan_label, memo.getContext().cluster_node_count, cost_config, statistics_derivation.getImportedGroups());
        }
        else
            report.text += formatChoicesReport(memo, cost_config, *labels, *fingerprints, extracted_nodes, plan_label, pins, report_level);
    }

    return result;
}

}
