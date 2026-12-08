#include <IO/WriteBufferFromString.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Interpreters/ConstantJoin.h>
#include <Interpreters/Context.h>
#include <Interpreters/GraceHashJoin.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/SpillingHashJoin.h>
#include <Interpreters/TableJoin.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/BlockNestedLoopJoinStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/InequalityJoinStep.h>
#include <Processors/QueryPlan/IntersectOrExceptStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/LimitRangeStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Optimizer.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/MultiwayMergeJoinStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/RelationStatisticsEstimator.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/considerEnablingParallelReplicas.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromLocalReplica.h>
#include <Processors/QueryPlan/ReadFromTimeSeries.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/LogicalExchangeStep.h>
#include <Processors/Transforms/DistinctSetFilter.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <fmt/ranges.h>

#include <algorithm>
#include <memory>
#include <ranges>
#include <stack>
#include <unordered_map>
#include <utility>
#include <vector>
#include <Common/StackWithMemoryTracking.h>

namespace DB
{

#if defined(DEBUG_OR_SANITIZER_BUILD)
namespace
{
void checkHeaders(const QueryPlan::Node & node, const std::string_view context_description, const size_t check_depth)
{
    if (check_depth == 0)
        return;

    const auto & parent_headers = node.step->getInputHeaders();
    for (auto child_id = 0U; child_id < node.children.size(); ++child_id)
    {
        const auto & child_node = *node.children[child_id];
        assertBlocksHaveEqualStructure(*parent_headers[child_id], *child_node.step->getOutputHeader(), context_description);
        checkHeaders(child_node, context_description, check_depth - 1);
    }
}
}
#endif

namespace ErrorCodes
{
extern const int INCORRECT_DATA;
extern const int TOO_MANY_QUERY_PLAN_OPTIMIZATIONS;
extern const int PROJECTION_NOT_USED;
}

namespace QueryPlanOptimizations
{

static bool canStopReadingInput(const IQueryPlanStep & step)
{
    if (typeid_cast<const LimitStep *>(&step))
        return true;
    /// A multiway inner merge finishes when any sorted input is exhausted.
    if (typeid_cast<const MultiwayMergeJoinStep *>(&step))
        return true;
    /// The input of a prefilled join can end after its first chunk. Its build is already sealed.
    if (const auto * filled_join = typeid_cast<const FilledJoinStep *>(&step))
        return filled_join->getJoin()->alwaysReturnsEmptySet();
    if (const auto * inequality = typeid_cast<const InequalityJoinStep *>(&step))
        return inequality->canStopReadingEarly();
    if (const auto * range = typeid_cast<const LimitRangeStep *>(&step))
        return range->canStopReadingEarly();
    if (const auto * creating_set = typeid_cast<const CreatingSetStep *>(&step))
        return creating_set->canStopReadingEarly();
    if (const auto * aggregation = typeid_cast<const AggregatingStep *>(&step))
    {
        const auto & params = aggregation->getParams();
        return params.keys_size && params.max_rows_to_group_by && params.group_by_overflow_mode == OverflowMode::BREAK;
    }
    if (const auto * sorting = typeid_cast<const SortingStep *>(&step))
    {
        const auto & limits = sorting->getSettings().size_limits;
        return limits.hasLimits() && limits.overflow_mode == OverflowMode::BREAK;
    }
    if (const auto * distinct = typeid_cast<const DistinctStep *>(&step))
    {
        const auto & limits = distinct->getSettings().set_size_limits;
        return distinct->getLimitHint() || (limits.hasLimits() && limits.overflow_mode == OverflowMode::BREAK)
            || calculateDistinctKeyColumnsPositions(*distinct->getInputHeaders().front(), distinct->getColumnNames()).empty();
    }
    if (const auto * limit_by = typeid_cast<const LimitByStep *>(&step))
    {
        const auto & header = *limit_by->getInputHeaders().front();
        return !limit_by->alwaysReadTillEnd() && std::ranges::all_of(limit_by->getColumns(), [&](const auto & name)
        {
            const auto & column = header.getByName(name).column;
            return column && isColumnConst(*column);
        });
    }
    return false;
}

/// A multi-input parent may stop consuming one input while draining the other.
static bool parentCanStopReadingInput(const Stack & stack)
{
    if (stack.size() < 2)
        return false;
    const auto & parent = *stack[stack.size() - 2].node;
    const auto * child = stack.back().node;
    if (const auto * set_op = typeid_cast<const IntersectOrExceptStep *>(parent.step.get()))
    {
        /// Both operators skip the right input when the left is empty. Only `INTERSECT`
        /// can stop the left input when its right input is empty.
        using Operator = IntersectOrExceptStep::Operator;
        return child == parent.children[1] || set_op->getOperator() == Operator::INTERSECT_ALL
            || set_op->getOperator() == Operator::INTERSECT_DISTINCT;
    }
    if (const auto * nested_loop = typeid_cast<const BlockNestedLoopJoinStep *>(parent.step.get()))
        return child == parent.children[1] && nested_loop->canStopReadingBuildEarly();

    const auto * step = typeid_cast<const JoinStep *>(parent.step.get());
    if (!step)
        return false;

    const auto & join = step->getJoin();
    const auto & table_join = join->getTableJoin();
    const bool is_build_input = parent.children[step->swap_streams ? 0 : 1] == child;

    /// A `PASTE JOIN` stops at the shorter input. A sorting-merge join only drains
    /// the remaining cursor if unmatched rows from that side belong in the result.
    if (join->pipelineType() == JoinPipelineType::YShaped)
        return is_build_input ? !isRightOrFull(table_join.kind()) : !isLeftOrFull(table_join.kind());

    /// A rewritten `INTERSECT DISTINCT` can stop either input when the other is empty.
    /// A rewritten `EXCEPT DISTINCT` must consume its logical left input. Its logical right
    /// input is the build of a `LEFT ANTI` join or the probe of a swapped `RIGHT ANTI` join.
    if (table_join.setOperation() == JoinSetOperation::IntersectDistinct
        || (table_join.setOperation() == JoinSetOperation::ExceptDistinct && is_build_input == isLeft(table_join.kind())))
        return true;

    if (!is_build_input)
        return false;
    const auto & limits = table_join.sizeLimits();
    if (!limits.hasLimits() || limits.overflow_mode != OverflowMode::BREAK)
        return false;

    /// A legacy grace join uses these limits to repartition. A switcher or partial merge join
    /// uses them to change algorithm or spill, and continues consuming its build input.
    return typeid_cast<const HashJoin *>(join.get()) || typeid_cast<const SpillingHashJoin *>(join.get())
        || typeid_cast<const ConstantJoin *>(join.get())
        || (typeid_cast<const GraceHashJoin *>(join.get()) && !join->getTableJoin().legacyJoinSizeLimitsTriggerSpilling());
}

static void invalidateAutoFingerprintProbeEstimates(QueryPlan::Node & root, bool result_can_stop_early)
{
    /// A downstream limit can stop a join before it consumes its probe. A filter on that
    /// join's probe can reduce its input. A filter or limit confined to its build side does neither.
    Stack stack;
    size_t early_stop_depth = 0;
    traverseQueryPlan(stack, root, [&](auto & node)
    {
        if (!early_stop_depth && (canStopReadingInput(*node.step) || parentCanStopReadingInput(stack)))
            early_stop_depth = stack.size();

        auto invalid = [&](size_t probe_index)
        {
            return result_can_stop_early || early_stop_depth || node.children.size() <= probe_index
                || !hasUnfilteredFingerprintProbeSource(*node.children[probe_index]);
        };

        if (auto * logical = typeid_cast<JoinStepLogical *>(node.step.get()))
        {
            if (logical->getJoinSettings().experimental_join_fingerprint_mode == 4 && invalid(0))
                logical->invalidateAutoFingerprintProbeEstimate();
        }
        else if (const auto * physical = typeid_cast<const JoinStep *>(node.step.get()))
        {
            const auto & join = physical->getJoin();
            if (join->getTableJoin().getFingerprintMode() == 4 && invalid(physical->swap_streams ? 1 : 0))
                join->invalidateAutoFingerprintProbeEstimate();
        }
    }, [&](const auto &)
    {
        if (stack.size() == early_stop_depth)
            early_stop_depth = 0;
    });
}


/// A pass that runs an optimization has to hand it the query's real settings. A default-constructed
/// `ExtraSettings` reads every field as zero, which silently turns the gated behaviour off - a filter that
/// stops short of a read, or a step description truncated to nothing - and the two passes had already
/// drifted apart by three fields. Build it here instead of at each call site, where one is easy to forget.
static Optimization::ExtraSettings makeExtraSettings(const QueryPlanOptimizationSettings & optimization_settings, const QueryPlan & query_plan)
{
    return {
        optimization_settings.max_step_description_length,
        optimization_settings.max_limit_for_vector_search_queries,
        optimization_settings.vector_search_with_rescoring,
        optimization_settings.vector_search_filter_strategy,
        optimization_settings.set_settings,
        optimization_settings.network_transfer_limits,
        optimization_settings.optimize_prewhere,
        optimization_settings.remove_unused_columns,
        optimization_settings.use_skip_indexes_for_top_k,
        optimization_settings.use_top_k_dynamic_filtering,
        optimization_settings.use_top_k_dynamic_filtering_for_variable_length_types,
        optimization_settings.use_top_k_dynamic_filtering_for_single_string_sort_column,
        optimization_settings.max_limit_for_top_k_optimization,
        optimization_settings.use_skip_indexes_on_data_read,
        optimization_settings.read_in_order,
        optimization_settings.read_in_order_through_join != 0,
        optimization_settings.join_swap_table,
        optimization_settings.enable_group_by_top_k_optimization,
        optimization_settings.top_k_optimization_observation_rows,
        optimization_settings.top_k_optimization_shared_boundary,
        optimization_settings.max_rows_to_group_by,
        optimization_settings.enable_group_by_top_k_dynamic_filtering,
        optimization_settings.use_query_condition_cache_for_top_k,
        optimization_settings.is_explain,
        optimization_settings.max_block_size,
        &query_plan,
        optimization_settings.push_down_volume_reducing_functions,
        optimization_settings.make_distributed_plan,
        optimization_settings.serialize_query_plan,
        optimization_settings.enable_parallel_replicas,
        optimization_settings.short_circuit_function_evaluation_disabled,
        optimization_settings.lower_array_join_function,
        optimization_settings.legacy_array_join_function_nondeterministic_evaluation,
        optimization_settings.enable_lazy_columns_replication,
        optimization_settings.filter_push_down_below_limit_by,
    };
}

static String describeProjectionRejections(const UnorderedMapWithMemoryTracking<String, String> & reject_reasons)
{
    if (reject_reasons.empty())
        return "no projection was considered";

    VectorWithMemoryTracking<String> formatted_reasons;
    for (const auto & [projection, reason] : reject_reasons)
        formatted_reasons.push_back(fmt::format("projection {} is rejected because {}", projection, reason));

    return fmt::format("{}", fmt::join(formatted_reasons, "; "));
}

void optimizeTreeFirstPass(
    const QueryPlanOptimizationSettings & optimization_settings,
    QueryPlan::Node & root,
    QueryPlan::Nodes & nodes,
    const QueryPlan & query_plan)
{
    lowerArrayJoinFunctions(root, nodes, makeExtraSettings(optimization_settings, query_plan));

    if (!optimization_settings.optimize_plan)
        return;

    struct Frame
    {
        QueryPlan::Node * node = nullptr;

        /// If not zero, traverse only depth_limit layers of tree (if no other optimizations happen).
        /// Otherwise, traverse all children.
        size_t depth_limit = 0;

        /// Next child to process.
        size_t next_child = 0;
    };

    const size_t max_optimizations_to_apply = optimization_settings.max_optimizations_to_apply;
    size_t total_applied_optimizations = 0;


    const Optimization::ExtraSettings extra_settings = makeExtraSettings(optimization_settings, query_plan);

    /// Whether the limit of optimizations is reached, checked before each optimization. EXPLAIN stops there and shows
    /// the plan as it is; a query throws.
    const auto limit_reached = [&]() -> bool
    {
        if (!max_optimizations_to_apply || max_optimizations_to_apply >= total_applied_optimizations)
            return false;

        if (optimization_settings.is_explain)
            return true;

        throw Exception(
            ErrorCodes::TOO_MANY_QUERY_PLAN_OPTIMIZATIONS,
            "Too many optimizations applied to query plan. Current limit {}",
            max_optimizations_to_apply);
    };

    /// Applies the local optimizations bottom-up until none applies any more, and with `remove_unused_columns_locally`
    /// the local mode of removing unused columns as one of them. Returns false where EXPLAIN is to stop at the limit
    /// of optimizations.
    const auto apply_local_optimizations = [&](bool remove_unused_columns_locally) -> bool
    {
        StackWithMemoryTracking<Frame> stack;
        stack.push({.node = &root});

        while (!stack.empty())
        {
            auto & frame = stack.top();

            /// If traverse_depth_limit == 0, then traverse without limit (first entrance)
            /// If traverse_depth_limit > 1, then traverse with (limit - 1)
            if (frame.depth_limit != 1)
            {
                /// Traverse all children first.
                if (frame.next_child < frame.node->children.size())
                {
                    stack.push({
                        .node = frame.node->children[frame.next_child],
                        .depth_limit = frame.depth_limit ? (frame.depth_limit - 1) : 0,
                    });

                    ++frame.next_child;
                    continue;
                }
            }

            /// An optimization applied to a child node may have changed a grandchild's
            /// output header (e.g., filter push-down modifies a filter step's DAG, which
            /// changes its output constness). The intermediate child step's cached input
            /// header becomes stale. Refresh it before running optimizations on this node,
            /// so that steps like mergeExpressions see consistent headers.
            for (size_t i = 0; i < frame.node->children.size(); ++i)
            {
                auto child_output = frame.node->children[i]->step->getOutputHeader();
                if (!blocksHaveEqualStructure(*frame.node->step->getInputHeaders()[i], *child_output))
                    frame.node->step->updateInputHeader(std::move(child_output), i);
            }

            size_t max_update_depth = 0;

            /// Tries to apply one optimization. Returns false where EXPLAIN is to stop at the limit of optimizations.
            const auto apply = [&](const auto & apply_optimization, [[maybe_unused]] std::string_view name) -> bool
            {
                if (limit_reached())
                    return false;

                auto update_depth = apply_optimization(frame.node, nodes, extra_settings);
                if (update_depth)
                {
#if defined(DEBUG_OR_SANITIZER_BUILD)
                    checkHeaders(*frame.node, fmt::format("after optimization {}", name), update_depth);
#endif
                    ++total_applied_optimizations;
                }
                max_update_depth = std::max<size_t>(max_update_depth, update_depth);
                return true;
            };

            /// Apply all optimizations.
            for (const auto & optimization : getOptimizations())
            {
                if (!(optimization_settings.*(optimization.is_enabled)))
                    continue;

                /// Just in case, skip optimization if it is not initialized.
                if (!optimization.apply)
                    continue;

                if (!apply(optimization.apply, optimization.name))
                    return false;
            }

            if (remove_unused_columns_locally && !apply(tryRemoveUnusedColumns, "removeUnusedColumns"))
                return false;

            /// Traverse `max_update_depth` layers of tree again.
            if (max_update_depth)
            {
                frame.depth_limit = max_update_depth;
                frame.next_child = 0;
                continue;
            }

            /// Nothing was applied.
            stack.pop();
        }

        return true;
    };

    if (!apply_local_optimizations(/*remove_unused_columns_locally=*/false))
        return;

    /// a pass over the whole plan, so the local optimizations run again after it
    if (optimization_settings.remove_unused_subcolumns && !limit_reached() && removeUnusedSubcolumns(root))
    {
        ++total_applied_optimizations;
        if (!apply_local_optimizations(/*remove_unused_columns_locally=*/false))
            return;
    }

    if (!optimization_settings.remove_unused_columns)
        return;

    /// Removing unused columns looks at the whole plan at once, so it runs after the local optimizations. Fewer columns
    /// can let more of them apply, so they run again, and the local mode of removing unused columns with them: a change
    /// of a step can leave columns below it unread. It counts as one optimization, under the same limit.
    if (limit_reached() || !removeUnusedColumns(root, RemoveUnusedColumnsMode::Global))
        return;

    ++total_applied_optimizations;
    apply_local_optimizations(/*remove_unused_columns_locally=*/true);
}

void tryMakeDistributedJoin(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings);
void tryMakeDistributedAggregation(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings);
void tryMakeDistributedSorting(const Stack & stack, QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings);
void tryMakeDistributedRead(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings);
void optimizeExchanges(QueryPlan::Node & root, const QueryPlanOptimizationSettings & optimization_settings);
void materializeConstantsForSetOperationBranches(QueryPlan::Node & root, QueryPlan::Nodes & nodes);
bool planContainsLogicalExchange(const QueryPlan::Node & root);
void checkCascadesSupported(const QueryPlan::Node & root);
void applyParallelReplicas(
    QueryPlan & query_plan,
    QueryPlan::Nodes & nodes,
    const QueryPlanOptimizationSettings & optimization_settings,
    const Optimization::ExtraSettings & extra_settings);

/// Rule for passes under `make_distributed_plan`: a pass that can turn a serializable step into a
/// non-serializable one, or insert one (read-in-order, distinct-in-order, aggregation-in-order,
/// lazy materialization and lazy FINAL, the scattered full-sorting merge join), must not run while
/// the distributed plan is being built. The fallback decision (`QueryPlan::applyDistributedPlanFallbackToLocal`)
/// is taken before this function on the unoptimized plan, so it stays correct only if no pass here
/// creates a step it did not see; `convertToDistributed` throws if one slips through. Nothing is
/// lost by skipping: every worker re-optimizes its fragment with `make_distributed_plan = 0` and
/// applies these passes to its own part of the plan.
void optimizeTreeSecondPass(
    const QueryPlanOptimizationSettings & optimization_settings, QueryPlan::Node & root, QueryPlan::Nodes & nodes, QueryPlan & query_plan)
{
    const size_t max_optimizations_to_apply = optimization_settings.max_optimizations_to_apply;
    UnorderedSetWithMemoryTracking<String> applied_projection_names;
    UnorderedMapWithMemoryTracking<String, String> projection_reject_reasons;
    bool has_reading_from_mt = false;

    const Optimization::ExtraSettings extra_settings = makeExtraSettings(optimization_settings, query_plan);

    Stack stack;

    /// Before the join reordering and index analysis below, which read the join kinds it rewrites.
    convertOuterJoinToInnerJoinTransitively(optimization_settings, root);

    /// Before index analysis, so the copied conjuncts take part in it, and before the runtime
    /// filters, which would hide the source filters
    bool predicates_were_propagated = false;
    if (optimization_settings.propagate_predicate_across_join && optimization_settings.query_plan_optimize_primary_key)
    {
        traverseQueryPlan(stack, root, NoOp{}, [&](auto & frame_node)
        {
            predicates_were_propagated |= tryPropagatePredicateAcrossEquiJoin(&frame_node, nodes, extra_settings) > 0;
        });
    }

    stack.push_back({.node = &root});

    while (!stack.empty())
    {
        if (optimization_settings.query_plan_optimize_primary_key)
            optimizePrimaryKeyConditionAndLimit(stack);

        updateQueryConditionCache(stack, optimization_settings);

        /// Must be executed after index analysis and before PREWHERE optimization.
        processAndOptimizeTextIndexFunctions(
            stack, nodes, optimization_settings.direct_read_from_text_index, optimization_settings.find_single_node_read, extra_settings);

        auto & frame = stack.back();

        /// Traverse all children first.
        if (frame.next_child < frame.node->children.size())
        {
            auto next_frame = Frame{.node = frame.node->children[frame.next_child]};
            ++frame.next_child;
            stack.push_back(next_frame);
            continue;
        }

        stack.pop_back();
    }

    if (!optimization_settings.correlated_subqueries_use_in_memory_buffer)
    {
        /// Sets taken out of the referenced subplans before they are cloned; re-attached below.
        PreparedSets::Subqueries materialized_sets;

        /// Materialize subplan references before other optimizations.
        traverseQueryPlan(stack, root, [&](auto & frame_node)
        {
            materializeQueryPlanReferences(frame_node, nodes, materialized_sets);
        });

        /// Remove CommonSubplanSteps (they must be not used at that point).
        traverseQueryPlan(stack, root, [&](auto & frame_node)
        {
            optimizeUnusedCommonSubplans(frame_node);
        });

        /// A single builder above the root dominates every copy of a materialized subplan, so each set
        /// is ready before any copy's `in()` is evaluated, regardless of join kind, join algorithm or
        /// scheduling. Every extracted set must be re-attached: a set with no builder left in the plan
        /// stays unbuilt, and `FunctionIn` then reports it as not ready.
        if (!materialized_sets.empty())
        {
            auto step = std::make_unique<DelayedCreatingSetsStep>(
                root.step->getOutputHeader(),
                std::move(materialized_sets),
                optimization_settings.network_transfer_limits,
                optimization_settings.prepared_sets_cache);

            auto * child = &nodes.emplace_back(std::move(root));
            root = QueryPlan::Node{std::move(step), {child}};
        }
    }

    /// Compute aggregation hash-table preallocation keys here, BEFORE join runtime filters are added
    /// in the traversal below. A join runtime filter injects a per-execution-random constant into the
    /// probe-side Filter (see `joinRuntimeFilter.cpp`); hashing a plan that contains it would make an
    /// aggregation's key differ across executions of the same query and defeat the size-stats cache.
    /// Join steps avoid this for exactly the same reason by computing their key before the filter is
    /// added. The plan here is already deterministic (post first pass and subplan materialization).
    setAggregationHashTableCacheKeys(optimization_settings, root);

    /// Join runtime filters are registered and found in the lookup of the thread's query context, so they need a query.
    const bool add_join_runtime_filters = optimization_settings.enable_join_runtime_filters && CurrentThread::tryGetQueryContext();
    bool join_runtime_filters_were_added = false;
    traverseQueryPlan(stack, root,
        [&](auto & frame_node)
        {
            optimizeJoinLogical(frame_node, nodes, optimization_settings);
            optimizeJoinLegacy(frame_node, nodes, optimization_settings);
            useMemoryBufferForCommonSubplanResult(frame_node, optimization_settings);
            markJoinInputsSortedByKey(frame_node);
        },
        [&](auto & frame_node)
        {
            /// The joins stay logical until after `applyParallelReplicas` below: it needs the final
            /// (reordered, runtime-filtered) join shape and clones a fragment, which only `JoinStepLogical`
            /// supports, and lazy materialization for joins reads the join expressions from it.
            if (add_join_runtime_filters)
                join_runtime_filters_were_added |= tryAddJoinRuntimeFilter(frame_node, nodes, optimization_settings);
        });

    /// Only a reference turns a `CommonSubplanStep` into a step that can be executed, so one whose references
    /// were all removed by an optimization, such as an unused join with a decorrelated subquery, is still here.
    if (optimization_settings.correlated_subqueries_use_in_memory_buffer)
        traverseQueryPlan(stack, root, [&](auto & frame_node) { optimizeUnusedCommonSubplans(frame_node); });

    /// `JoinStepLogical::preCalculateKeys` computes an expression key below the join, after which the join no longer
    /// reads the columns the key was computed from. Prune them, or the join carries them as payload.
    if (join_runtime_filters_were_added && optimization_settings.remove_unused_columns)
        removeUnusedColumns(root, RemoveUnusedColumnsMode::Global);

    /// A new filter node has to be pushed down. Runtime filters are re-merged unconditionally as
    /// before; a copied predicate alone is no reason to run a rewrite the user turned off
    const bool rewrite_regardless_of_settings = join_runtime_filters_were_added;
    if (join_runtime_filters_were_added || predicates_were_propagated)
    {
        traverseQueryPlan(stack, root,
            [&](auto & frame_node)
            {
                /// If there are multiple Expression nodes below Filter node then we need to repeat merging Filter and Expression
                while (true)
                {
                    size_t changed_nodes = 0;
                    /// The rerun has to see the same `extra_settings` the main passes do. A
                    /// default-constructed struct reads every field as zero, and
                    /// `max_step_description_length` coming out 0 truncates the description of every step
                    /// merged here to the empty string.
                    if (rewrite_regardless_of_settings || optimization_settings.merge_expressions)
                        changed_nodes += tryMergeExpressions(&frame_node, nodes, extra_settings);
                    if (rewrite_regardless_of_settings || optimization_settings.merge_filters)
                        changed_nodes += tryMergeFilters(&frame_node, nodes, extra_settings);
                    if (rewrite_regardless_of_settings || optimization_settings.filter_push_down)
                        changed_nodes += tryPushDownFilter(&frame_node, nodes, extra_settings);

                    if (!changed_nodes)
                        break;
                }

                /// `tryMergeExpressions` fuses an expression step into a filter step, which makes those
                /// expressions required outputs of the filter, so they run on the rows the filter removes.
                /// `trySplitFilter` splits such a filter; it also extracts a logical join's ON conditions.
                if ((rewrite_regardless_of_settings || optimization_settings.split_filter)
                    && typeid_cast<FilterStep *>(frame_node.step.get()))
                    trySplitFilter(&frame_node, nodes, extra_settings);
            });

        /// After the __applyFilter conjuncts settled, register them on the reading steps
        /// (both the read-time index analysis and seal-gated reading consume them).
        if (join_runtime_filters_were_added
            && (optimization_settings.enable_join_runtime_filters_index_analysis
                || optimization_settings.join_seal_gated_reading))
            traverseQueryPlan(stack, root, [&](auto &) { collectAppliedJoinRuntimeFilters(stack); });
    }

    invalidateAutoFingerprintProbeEstimates(root, optimization_settings.result_limit_can_stop_reading);

    /// The runtime `FilterStep`s added and pushed down just above are invisible to the
    /// `updateQueryConditionCache` walk at the beginning of this function, but they change the
    /// running TopK threshold. Re-walk the plan so a TopK read under such a filter stops reusing and
    /// writing threshold-dependent query condition cache entries.
    if (join_runtime_filters_were_added && optimization_settings.use_query_condition_cache)
    {
        Stack top_k_qcc_stack;
        top_k_qcc_stack.push_back({.node = &root});
        while (!top_k_qcc_stack.empty())
        {
            disableTopKQueryConditionCacheUnderNonDeterministicFilters(top_k_qcc_stack, optimization_settings);

            auto & top_k_qcc_frame = top_k_qcc_stack.back();
            if (top_k_qcc_frame.next_child < top_k_qcc_frame.node->children.size())
            {
                auto * next_node = top_k_qcc_frame.node->children[top_k_qcc_frame.next_child];
                ++top_k_qcc_frame.next_child;
                top_k_qcc_stack.push_back({.node = next_node});
                continue;
            }

            top_k_qcc_stack.pop_back();
        }
    }

    /// Do PREWHERE optimization after all possible filters including JOIN runtime filters were pushed down
    if (optimization_settings.optimize_prewhere)
    {
        traverseQueryPlan(stack, root,
            [&](auto & frame_node)
            {
                optimizePrewhere(frame_node, optimization_settings.remove_unused_columns);
            });
    }

    /// Some plans are optimized more than once (e.g. StorageMerge child plans, set subplans). The
    /// tryMakeDistributed* transforms are not idempotent - a second pass would wrap the same steps
    /// into exchanges again - so run them only on a plan that has no exchanges yet.
    const bool make_distributed_plan = optimization_settings.make_distributed_plan
        && !planContainsLogicalExchange(root);


    /// Cascades runs only when both settings are on (see below); `enable_cascades_optimizer`
    /// alone (with `make_distributed_plan = 0`) keeps the normal single-node optimizer.
    const bool cascades_active = make_distributed_plan && optimization_settings.enable_cascades_optimizer;

    applyParallelReplicas(query_plan, nodes, optimization_settings, extra_settings);

    /// Lazy materialization for plans with joins works on the join expressions, so it runs while the joins
    /// are still logical. That is after PREWHERE optimization, which needs a filter right above the read,
    /// and before reading in order, which would turn the full sorting it starts from into a partial one.
    /// Not for a plan whose parts run elsewhere, since the lazy read has to run where the main one does. That is asked of
    /// the setting rather than of this pass, as the other lazy materialization does: a plan that has its exchanges
    /// already, optimized again, is still distributed, and its lazy steps could not be sent to the workers.
    bool lazy_materialization_applied = false;
    if (optimization_settings.optimize_lazy_materialization && optimization_settings.lazy_materialization_for_join
        && !optimization_settings.enable_parallel_replicas && !optimization_settings.make_distributed_plan)
    {
        chassert(stack.empty());
        stack.push_back({.node = &root});
        while (!stack.empty())
        {
            auto & frame = stack.back();

            if (frame.next_child == 0
                && optimizeLazyMaterialization3(*frame.node, query_plan, nodes, optimization_settings))
            {
                lazy_materialization_applied = true;
                stack.pop_back();
                continue;
            }

            if (frame.next_child < frame.node->children.size())
            {
                auto next_frame = Frame{.node = frame.node->children[frame.next_child]};
                ++frame.next_child;
                stack.push_back(next_frame);
                continue;
            }

            stack.pop_back();
        }
    }

    traverseQueryPlan(stack, root,
        [&](auto & frame_node)
        {
            if (optimization_settings.read_in_order && !make_distributed_plan)
                optimizeReadInOrder(frame_node, nodes, optimization_settings);

            if (optimization_settings.distinct_in_order && !make_distributed_plan)
                optimizeDistinctInOrder(stack, nodes, optimization_settings);
        },
        [&](auto & frame_node)
        {
            /// After all children were processed, try to apply distributed read, join and aggregation optimizations.
            if (make_distributed_plan && !optimization_settings.enable_cascades_optimizer)
            {
                tryMakeDistributedJoin(frame_node, nodes, optimization_settings);
                tryMakeDistributedAggregation(frame_node, nodes, optimization_settings);
                tryMakeDistributedSorting(stack, frame_node, nodes, optimization_settings);
                tryMakeDistributedRead(frame_node, nodes, optimization_settings);
            }
        });

    /// Distributed joins now live inside fragments and are converted by each fragment's own
    /// re-optimization. Convert the joins left in the outer plan (non-distributed kinds, or all of them
    /// when nothing was distributed).
    traverseQueryPlan(stack, root,
        [&](auto &) {},
        [&](auto & frame_node)
        {
            convertLogicalJoinToPhysical(frame_node, nodes, optimization_settings);
            skipDeduplicationAfterSetOperationJoin(frame_node);
        });

    /// the conversion makes the pre-join expressions, also without plan optimizations
    lowerArrayJoinFunctions(root, nodes, extra_settings);

    /// The runtime filters were pushed down while the joins were logical, so merge what the conversion
    /// added around the joins, as that push-down did when the joins were converted before it. With the
    /// same `extra_settings`: a default-constructed one truncates the description of a merged step.
    if (join_runtime_filters_were_added)
    {
        traverseQueryPlan(stack, root,
            [&](auto & frame_node)
            {
                while (tryMergeExpressions(&frame_node, nodes, extra_settings) + tryMergeFilters(&frame_node, nodes, extra_settings))
                {
                }
            });
    }

    /// The pass only recognizes physical `JoinStep`, so this is the first point where lazy column indexing
    /// can be applied. Joins inside a shipped fragment get it from the fragment's own re-optimization on
    /// the replica.
    if (optimization_settings.min_columns_for_join_lazy_indexing != 0)
    {
        traverseQueryPlan(stack, root,
            [&](auto & frame_node)
            {
                optimizeJoinLazyIndexing(frame_node, nodes, optimization_settings);
            });
    }

    /// Run Cascades optimizer after all push down and join order optimizations.
    /// Only `convertToDistributed` can execute the exchange steps Cascades produces;
    /// without `make_distributed_plan` they would build as no-op pipeline steps (e.g.
    /// partial aggregation states reaching consumers unmerged).
    if (make_distributed_plan && optimization_settings.enable_cascades_optimizer)
    {
        checkCascadesSupported(root);
        CascadesOptimizer cascades_optimizer(query_plan, optimization_settings);
        cascades_optimizer.optimize();
    }

    stack.push_back({.node = &root});
    while (!stack.empty())
    {
        {
            /// NOTE: frame cannot be safely used after stack was modified.
            auto & frame = stack.back();

            if (frame.next_child == 0)
            {
                has_reading_from_mt |= typeid_cast<const ReadFromMergeTree *>(frame.node->step.get()) != nullptr;
                const bool is_aggregation_step = typeid_cast<const AggregatingStep *>(frame.node->step.get()) || typeid_cast<const DistinctStep *>(frame.node->step.get());

                if (optimization_settings.optimize_projection && is_aggregation_step)
                {
                    auto result = optimizeUseAggregateProjections(*frame.node, nodes, optimization_settings);
                    projection_reject_reasons.merge(result.projection_reject_reasons);
                    if (result.applied_projection)
                        applied_projection_names.insert(*result.applied_projection);
                }

                if (optimization_settings.query_plan_optimize_count_from_text_index)
                    optimizeTrivialCountFromTextIndex(*frame.node, nodes, optimization_settings);

                /// Exchanges do not preserve the order an in-order aggregation needs, so keep
                /// hash aggregation whenever a distributed plan is intended.
                if (optimization_settings.aggregation_in_order && !optimization_settings.make_distributed_plan)
                    optimizeAggregationInOrder(*frame.node, nodes, optimization_settings, /*before_projections=*/true);
            }

            /// Traverse all children first.
            if (frame.next_child < frame.node->children.size())
            {
                auto next_frame = Frame{.node = frame.node->children[frame.next_child]};
                ++frame.next_child;
                stack.push_back(next_frame);
                continue;
            }
        }

        const auto * reading = typeid_cast<const ReadFromMergeTree *>(stack.back().node->step.get());
        if (reading && optimization_settings.optimize_projection)
        {
            auto result = optimizeUseNormalProjections(stack, nodes, optimization_settings);
            projection_reject_reasons.merge(result.projection_reject_reasons);
            if (result.applied_projection)
            {
                applied_projection_names.insert(*result.applied_projection);

                if (max_optimizations_to_apply && max_optimizations_to_apply < applied_projection_names.size())
                {
                    /// Limit only first pass in EXPLAIN mode.
                    if (!optimization_settings.is_explain)
                        throw Exception(
                            ErrorCodes::TOO_MANY_QUERY_PLAN_OPTIMIZATIONS,
                            "Too many projection optimizations applied to query plan. Current limit {}",
                            max_optimizations_to_apply);
                }

                /// Stack is updated after this optimization and frame is not valid anymore.
                /// Try to apply optimizations again to newly added plan steps.
                --stack.back().next_child;
                continue;
            }
        }

        stack.pop_back();
    }

    traverseQueryPlan(stack, root,
        [&](auto & frame_node)
        {
            /// After the normal projections are chosen, except for parallel replicas (see `optimizeAggregationInOrder`).
            if (optimization_settings.aggregation_in_order && !optimization_settings.make_distributed_plan)
                optimizeAggregationInOrder(frame_node, nodes, optimization_settings, /*before_projections=*/false);

            if (optimization_settings.aggregate_partitions_independently)
                optimizeAggregationPerPartition(frame_node, nodes, optimization_settings);

            if (optimization_settings.limit_by_partitions_independently)
                optimizeLimitByPerPartition(frame_node, nodes, optimization_settings);

            if (optimization_settings.distinct_partitions_independently)
                optimizeDistinctPerPartition(frame_node, nodes, optimization_settings);

            if (optimization_settings.creating_set_partitions_independently)
                optimizeCreatingSetPerPartition(frame_node, nodes, optimization_settings);

            /// Skip when Cascades is enabled: it treats sorting as a physical property and
            /// strips `SortingStep::Full`, which this heuristic would otherwise rewrite to
            /// `FinishSorting` first.
            if (optimization_settings.read_in_order && !cascades_active)
                optimizeReadInOrder(frame_node, nodes, optimization_settings);

            /// After `optimizeReadInOrder`: a window sorting converted to `FinishSorting` (see
            /// `query_plan_reuse_storage_ordering_for_window_functions`) merges the streams read in order
            /// and must not request per-partition reading.
            if (optimization_settings.window_partitions_independently)
                optimizeWindowPerPartition(frame_node, nodes, optimization_settings);

            if (optimization_settings.distinct_in_order && !cascades_active)
                optimizeDistinctInOrder(stack, nodes, optimization_settings);

            if (optimization_settings.limit_by_in_order)
                optimizeLimitByInOrder(frame_node, nodes, optimization_settings);

            if (optimization_settings.push_limit_by_into_sort)
                pushLimitByIntoSort(stack, optimization_settings.push_down_limit_below_limit_by);
        });

    /// After PREWHERE promotion, projection replacement and the read-in-order decision: each changes the
    /// PREWHERE the TopK filter joins, or whether it is added.
    traverseQueryPlan(stack, root,
        [&](auto & frame_node)
        {
            installTopKDynamicFilter(frame_node, nodes);
        });

    /// Find ReadFromLocalParallelReplicaStep and replace with optimized local plan.
    /// Place it after projection optimization to avoid executing projection optimization twice in the local plan,
    /// Which would cause an exception when force_use_projection is enabled.
    bool read_from_local_parallel_replica_plan = false;
    stack.push_back({.node = &root});
    while (!stack.empty())
    {
        auto & frame = stack.back();

        /// Traverse all children first.
        if (frame.next_child < frame.node->children.size())
        {
            auto next_frame = Frame{.node = frame.node->children[frame.next_child]};
            ++frame.next_child;
            stack.push_back(next_frame);
            continue;
        }
        if (auto * read_from_local = typeid_cast<ReadFromLocalParallelReplicaStep *>(frame.node->step.get()))
        {
            read_from_local_parallel_replica_plan = true;

            /// The local plan is the initiator's share of a parallel-replicas read. The only thing it must
            /// agree on with the remote replicas is the coordination mode (Default / WithOrder / ReverseOrder)
            /// announced to the shared coordinator — everything else stays local (each replica announces its
            /// own ranges and the coordinator reconciles them). That mode is a pure function of
            /// `query_info.input_order_info`, which is set only by `ReadFromMergeTree::requestReadingInOrder`.
            /// So keep the outer `optimization_settings` (it carries the contracts this local plan must be
            /// optimized under — deferred set building, reused index/PK analysis, etc.) and override, with the
            /// subquery's values, exactly the settings that gate an optimization which can call
            /// `requestReadingInOrder`: `optimizeReadInOrder` (`read_in_order`, `read_in_order_through_join`
            /// and, for a sort with window partitions, `reuse_storage_ordering_for_window_functions`),
            /// `optimizeAggregationInOrder` (`aggregation_in_order`), `optimizeDistinctInOrder`
            /// (`distinct_in_order`) and `optimizeLimitByInOrder` (`limit_by_in_order`; it skips parallel
            /// replicas reads for now, but takes the subquery's value so that this stays correct once it does
            /// not). Also take `push_limit_by_into_sort`: `pushLimitByIntoSort` does not request reading in
            /// order, but it decides whether the read opts out of `PrefetchingConcatProcessor`, which should
            /// follow the same settings as the rest of the read-in-order decision. If a new such optimization
            /// is added, its gate must be added here too.
            auto local_optimization_settings = optimization_settings;
            if (auto local_context = read_from_local->getContext())
            {
                const QueryPlanOptimizationSettings subquery_optimization_settings(local_context);
                local_optimization_settings.read_in_order = subquery_optimization_settings.read_in_order;
                local_optimization_settings.read_in_order_through_join = subquery_optimization_settings.read_in_order_through_join;
                local_optimization_settings.distributed_plan_read_in_order = subquery_optimization_settings.distributed_plan_read_in_order;
                local_optimization_settings.aggregation_in_order = subquery_optimization_settings.aggregation_in_order;
                local_optimization_settings.distinct_in_order = subquery_optimization_settings.distinct_in_order;
                local_optimization_settings.limit_by_in_order = subquery_optimization_settings.limit_by_in_order;
                local_optimization_settings.push_limit_by_into_sort = subquery_optimization_settings.push_limit_by_into_sort;
                local_optimization_settings.reuse_storage_ordering_for_window_functions
                    = subquery_optimization_settings.reuse_storage_ordering_for_window_functions;
                local_optimization_settings.enable_parallel_replicas = false;
                /// Plan-based PR adds the join runtime filters on the outer plan before cloning the
                /// fragment, so they are already in this local plan; re-adding them would filter the
                /// coordinated read twice. Classic PR (this same step, with parallel_replicas_local_plan)
                /// builds a fresh local plan with no filters yet, so it must still add them.
                if (optimization_settings.enable_parallel_replicas)
                    local_optimization_settings.enable_join_runtime_filters = false;
            }

            auto local_plan = read_from_local->extractQueryPlan();
            local_plan->optimize(local_optimization_settings);

            auto * local_plan_node = frame.node;
            query_plan.replaceNodeWithPlan(local_plan_node, std::move(*local_plan));

            /// The local plan was optimized under `local_optimization_settings`, so merge the seam it
            /// forms with the outer plan under the same ones.
            if (local_optimization_settings.merge_expressions)
                tryMergeExpressions(local_plan_node, nodes, makeExtraSettings(local_optimization_settings, query_plan));

            /// The merge after the join runtime filters ran while this plan was still opaque, so give it the
            /// same merge, or it keeps steps the single-node plan has merged (e.g. the part of an expression
            /// split off by pushing a runtime filter through it) and automatic parallel replicas cannot match
            /// the two plans.
            if (join_runtime_filters_were_added)
            {
                Stack local_stack;
                const auto local_extra_settings = makeExtraSettings(local_optimization_settings, query_plan);
                traverseQueryPlan(local_stack, *local_plan_node,
                    [&](auto & frame_node)
                    {
                        while (tryMergeExpressions(&frame_node, nodes, local_extra_settings)
                               + tryMergeFilters(&frame_node, nodes, local_extra_settings))
                        {
                        }
                    });
            }
        }
        else if (auto * read_from_time_series = typeid_cast<ReadFromTimeSeriesStep *>(frame.node->step.get()))
        {
            QueryPlanOptimizationSettings sub_settings(read_from_time_series->getReadContext());
            /// The sub-plan becomes part of the current plan, so it must follow the current plan's
            /// distributed-plan decision, which the read context (copied before that decision) does not carry.
            sub_settings.make_distributed_plan = optimization_settings.make_distributed_plan;
            auto sub_plan = read_from_time_series->extractQueryPlan();
            sub_plan->optimize(sub_settings);

            auto * sub_plan_node = frame.node;
            query_plan.replaceNodeWithPlan(sub_plan_node, std::move(*sub_plan));

            if (optimization_settings.merge_expressions)
                tryMergeExpressions(sub_plan_node, nodes, extra_settings);
        }

        stack.pop_back();
    }
    if (read_from_local_parallel_replica_plan && optimization_settings.remove_redundant_sorting)
        tryRemoveRedundantSorting(&root);
    /// Optimize exchanges
    if (optimization_settings.make_distributed_plan && optimization_settings.distributed_plan_optimize_exchanges)
        optimizeExchanges(root, optimization_settings);

    /// Force set-operation branches to expose full columns so they agree after a fragment is serialized
    /// and constness is re-derived per step. A plan with no exchanges is never split into serialized
    /// fragments (`convertToDistributed` keeps it as a single stage executed in this process), so it
    /// must keep its constants: e.g. a child plan of `ReadFromMerge` is united into the parent pipeline
    /// in-process, and materializing the constants of a `Union` inside one child (such as a `Buffer`
    /// table reading its destination table and its buffers) while a sibling child keeps them const
    /// breaks the equal-headers invariant across the children of `ReadFromMerge`.
    if (optimization_settings.make_distributed_plan && planContainsLogicalExchange(root))
        materializeConstantsForSetOperationBranches(root, nodes);

    /// Vector search first pass optimization sets up everything for vector index usage.
    /// In the 2nd pass, we optimize further by attempting to do an "index-only scan"
    /// or by filtering rescoring queries to vector-index candidate rows.
    if (optimization_settings.try_use_vector_search)
    {
        chassert(stack.empty());
        stack.push_back({.node = &root});
        while (!stack.empty())
        {
            auto & frame = stack.back();

            if (frame.next_child == 0)
            {
                if (optimizeVectorSearchWithVectorIndexSecondPass(root, stack, nodes, extra_settings))
                    break;
            }

            /// Traverse all children first.
            if (frame.next_child < frame.node->children.size())
            {
                auto next_frame = Frame{.node = frame.node->children[frame.next_child]};
                ++frame.next_child;
                stack.push_back(next_frame);
                continue;
            }

            stack.pop_back();
        }
        while (!stack.empty()) /// Vector search only for 1 substree with ORDER BY..LIMIT
            stack.pop_back();
    }

    /// Quantized-codes brute-force vector search: for tables without a vector similarity index but with a vector column
    /// carrying a `Quantize(...)` codec (which stores a quantized companion subcolumn), rewrite ORDER BY distance LIMIT
    /// into a two-stage shortlist-then-rescore. It must run before lazy materialization so that the latter defers the
    /// heavy vector column on the inner shortlist.
    if (optimization_settings.try_use_vector_search)
    {
        chassert(stack.empty());
        stack.push_back({.node = &root});
        while (!stack.empty())
        {
            auto & frame = stack.back();

            if (frame.next_child == 0)
            {
                if (optimizeVectorSearchWithQuantizedCodes(root, stack, nodes, extra_settings, optimization_settings.max_limit_for_lazy_materialization))
                    break;
            }

            if (frame.next_child < frame.node->children.size())
            {
                auto next_frame = Frame{.node = frame.node->children[frame.next_child]};
                ++frame.next_child;
                stack.push_back(next_frame);
                continue;
            }

            stack.pop_back();
        }
        while (!stack.empty())
            stack.pop_back();
    }

    /// projection optimizations can introduce additional reading step
    /// so, applying lazy materialization after it, since it's dependent on reading step
    if ((optimization_settings.optimize_lazy_materialization || optimization_settings.optimize_lazy_final) && !optimization_settings.make_distributed_plan)
    {
        chassert(stack.empty());
        stack.push_back({.node = &root});
        while (!stack.empty())
        {
            auto & frame = stack.back();

            /// A lazy branch must stay within one fragment; below a logical exchange it belongs to another one.
            if (frame.next_child == 0 && dynamic_cast<const LogicalExchangeStep *>(frame.node->step.get()))
            {
                stack.pop_back();
                continue;
            }

            if (frame.next_child == 0 && optimization_settings.optimize_lazy_materialization)
            {
                if (optimizeLazyMaterialization2(
                        *frame.node, query_plan, nodes, optimization_settings, optimization_settings.max_limit_for_lazy_materialization))
                {
                    lazy_materialization_applied = true;

                    /// Merge Expression/Filter steps (on enter) and apply lazy FINAL
                    /// (on leave) in the transformed subtree.
                    Stack sub_stack;
                    traverseQueryPlan(sub_stack, *frame.node,
                        [&](QueryPlan::Node & node)
                        {
                            tryMergeExpressions(&node, nodes, extra_settings);
                            tryMergeFilters(&node, nodes, extra_settings);
                        },
                        [&](QueryPlan::Node &)
                        {
                            if (optimization_settings.optimize_lazy_final)
                                optimizeLazyFinal(sub_stack, query_plan, nodes, optimization_settings);
                        });

                    stack.pop_back();
                    continue;
                }
            }

            /// Traverse all children first.
            if (frame.next_child < frame.node->children.size())
            {
                auto next_frame = Frame{.node = frame.node->children[frame.next_child]};
                ++frame.next_child;
                stack.push_back(next_frame);
                continue;
            }

            if (optimization_settings.optimize_lazy_final)
                optimizeLazyFinal(stack, query_plan, nodes, optimization_settings);

            stack.pop_back();
        }
    }

    /// The passes after the merge of the expressions leave adjacent expressions: PREWHERE puts one in the place of a filter
    /// it takes entirely, lazy materialization for joins adds one above `JoinLazyColumnsStep`. Merge them, as optimizing the
    /// plan again would: a plan fragment of plan-based parallel replicas is optimized again, and automatic parallel replicas
    /// can't match it with this plan otherwise. Not with the optimizations off, as for a mutation, whose expressions are a chain
    /// of one step per mutation: merged, the chain would be one DAG as deep as the number of mutations.
    if (optimization_settings.optimize_plan && optimization_settings.merge_expressions)
    {
        traverseQueryPlan(stack, root, NoOp{},
            [&](auto & frame_node)
            {
                if (typeid_cast<const ExpressionStep *>(frame_node.step.get()))
                    while (tryMergeExpressions(&frame_node, nodes, extra_settings))
                    {
                    }
            });
    }

    /// The merges above rebuild `FilterStep`s and drop the QCC key, so re-walk to set it again
    if (optimization_settings.use_query_condition_cache
        && (join_runtime_filters_were_added || predicates_were_propagated || lazy_materialization_applied))
    {
        Stack qcc_stack;
        qcc_stack.push_back({.node = &root});
        while (!qcc_stack.empty())
        {
            updateQueryConditionCache(qcc_stack, optimization_settings);

            auto & qcc_frame = qcc_stack.back();
            if (qcc_frame.next_child < qcc_frame.node->children.size())
            {
                auto * next_node = qcc_frame.node->children[qcc_frame.next_child];
                ++qcc_frame.next_child;
                qcc_stack.push_back({.node = next_node});
                continue;
            }

            qcc_stack.pop_back();
        }
    }

    if (optimization_settings.force_use_projection && !optimization_settings.skip_forced_projection_check && has_reading_from_mt
        && applied_projection_names.empty())
        throw Exception(
            ErrorCodes::PROJECTION_NOT_USED,
            "No projection is used when optimize_use_projections = 1 and force_optimize_projection = 1: {}",
            describeProjectionRejections(projection_reject_reasons));

    if (!optimization_settings.force_projection_name.empty() && has_reading_from_mt
        && !applied_projection_names.contains(optimization_settings.force_projection_name))
    {
        auto it = projection_reject_reasons.find(optimization_settings.force_projection_name);
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Projection {} is specified in setting force_optimize_projection_name but not used: {}",
            optimization_settings.force_projection_name,
            it != projection_reject_reasons.end() ? it->second : "the projection was not considered by any read");
    }

    /// Before `applyOrder`: a window sorting read by layers keeps one stream per layer, which it may advertise.
    if (optimization_settings.read_in_order && !make_distributed_plan)
        optimizeWindowByLayers(root);

    /// Trying to reuse sorting property for other steps.
    applyOrder(optimization_settings, root);

    /// Push LIMIT into aggregation-in-order when ORDER BY matches GROUP BY.
    /// Must run after applyOrder, which converts SortingStep to FinishSorting.
    if (optimization_settings.optimize_aggregation_in_order_limit)
        optimizeLimitForAggregationInOrder(root);

    /// Propagate stream disjointness so that DISTINCT / LIMIT BY / GROUP BY can skip merging streams.
    applyStreamDisjointness(optimization_settings, root);

    /// Before the sharding, which splits all inputs of the multiway join by the same ranges.
    if (optimization_settings.query_plan_join_multiway_merge && !optimization_settings.make_distributed_plan)
        optimizeMultiwayMergeJoin(root);

    if (optimization_settings.query_plan_join_shard_by_pk_ranges)
        optimizeJoinByShards(root);

    /// After `optimizeJoinByShards`, which claims its reads first.
    if (optimization_settings.query_plan_join_shard_by_partitions)
        optimizeJoinByPartitions(root);
    /// Runs after the filters were pushed down into the reading steps: the mark is detected
    /// from the `__applyFilter` conjunct of the reading step's own filter.
    if (optimization_settings.join_seal_gated_reading)
        markSealGatedReading(root);

    /// Shard `parallel_full_sorting_merge` joins by the hash of the join keys. The `join_algorithm`
    /// choice is the gate (this is a no-op unless a join uses that algorithm).
    ///
    /// Skipped while building a distributed plan (`make_distributed_plan`): `convertToScatteredFullSort`
    /// gives the merge-join `SortingStep` a non-empty `partition_by_description`, which is not
    /// serializable for remote execution (`SortingStep::isSerializable`), so `convertToDistributed`
    /// would reject such a fragment. Today the pass already cannot fire here - a distributed plan keeps
    /// its joins logical (`convertLogicalJoinToPhysical` returns early on `make_distributed_plan`), and
    /// this pass only matches a physical `JoinStep` - so the join stays a single (serializable) merge
    /// join and the physical join is built per fragment on the worker. The explicit guard documents and
    /// preserves that invariant even if join physicalization is ever reordered. Local, single-fragment
    /// distributed plans are re-optimized with `make_distributed_plan = false` and still get sharded.
    if (!optimization_settings.make_distributed_plan)
        optimizeParallelFullSortingMergeJoin(root, optimization_settings.max_threads);

    /// After every pass that converts a full sorting or gives it partitions.
    traverseQueryPlan(stack, root, [&](auto & frame_node) { disableSpreadingSmallReadUnderFullSorting(frame_node); });

    /// Run after every optimization that can rewrite aggregation, sorting, projections,
    /// distributed fragments, or parallel replicas. This placement makes the pass a pure
    /// admission check: no later optimization needs to retract the heap or its synthetic sort.
    /// Automatic parallel replicas runs later, but replaces the whole plan by one optimized on its own.
    if (optimization_settings.enable_group_by_top_k_optimization)
    {
        if (optimization_settings.distributed_group_by_top_k)
            applyGroupByTopKOfInitiator(root, nodes, optimization_settings.distributed_group_by_top_k, extra_settings);
        traverseQueryPlan(stack, root, [&](auto & frame_node) { tryOptimizeGroupByTopK(&frame_node, nodes, extra_settings); });
    }

    /// Runs behind every rewrite of the HAVING filter it reads, and behind the pass above, whose `top_k` it refuses.
    if (optimization_settings.aggregation_having_prefilter)
    {
        traverseQueryPlan(
            stack, root, [&](auto & frame_node) { tryPushHavingPrefilterIntoAggregation(&frame_node, nodes, extra_settings); });
    }

    /// After every pass that changes the plan, so that the plan it measures and switches is the settled one.
    considerEnablingParallelReplicas(optimization_settings, root, query_plan);

    /// After every optimization that can replace the reading step: the aggregation relies on the layers of the read.
    if (optimization_settings.aggregation_in_order && !optimization_settings.make_distributed_plan)
        traverseQueryPlan(stack, root, [&](auto & frame_node) { optimizeAggregationInOrderLayers(frame_node); });

    /// Run after every optimization that works with `SortingStep`, so that it only changes how the sorting is executed.
    /// Keep `SortingStep` while building distributed fragments; replace it only when optimizing a local executable plan.
    if (optimization_settings.use_shuffle_for_order_by_rand && !optimization_settings.make_distributed_plan)
        traverseQueryPlan(stack, root, [&](auto & frame_node) { useShuffleForOrderByRand(frame_node); });

    /// After every pass that merges, splits or moves expression steps.
    disableCompilationOverAtMostOneRow(root);

    /// Last: it reads the final consumers of every remote read.
    allowReadingShardsFromSeveralReplicas(root);

    /// Later rewrites can add filters after physical join construction. Recheck the final probe budget.
    invalidateAutoFingerprintProbeEstimates(root, optimization_settings.result_limit_can_stop_reading);
}

void addStepsToBuildSets(
    const QueryPlanOptimizationSettings & optimization_settings, QueryPlan & plan, QueryPlan::Node & root, QueryPlan::Nodes & nodes)
{
    Stack stack;
    stack.push_back({.node = &root});

    while (!stack.empty())
    {
        /// NOTE: frame cannot be safely used after stack was modified.
        auto & frame = stack.back();

        if (frame.next_child == 0)
            removeSetsOfAlwaysFalseScope(*frame.node, nodes);

        /// Traverse all children first.
        if (frame.next_child < frame.node->children.size())
        {
            auto next_frame = Frame{.node = frame.node->children[frame.next_child]};
            ++frame.next_child;
            stack.push_back(next_frame);
            continue;
        }

        addPlansForSets(optimization_settings, plan, *frame.node, nodes);

        stack.pop_back();
    }
}


}
}
