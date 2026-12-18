#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>

#include <Columns/ColumnConst.h>
#include <Common/typeid_cast.h>
#include <DataTypes/hasNullable.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/SetVariants.h>
#include <Interpreters/TableJoin.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FractionalLimitStep.h>
#include <Processors/QueryPlan/FractionalOffsetStep.h>
#include <Processors/QueryPlan/IntersectOrExceptStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/LimitRangeStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/NegativeLimitByStep.h>
#include <Processors/QueryPlan/NegativeLimitStep.h>
#include <Processors/QueryPlan/NegativeOffsetStep.h>
#include <Processors/QueryPlan/OffsetStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/Transforms/DistinctSetFilter.h>
#include <Processors/Transforms/ExternalGroupLimitTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

namespace DB::QueryPlanOptimizations
{

static bool consumesRowsByPosition(const IQueryPlanStep & step)
{
    return typeid_cast<const LimitStep *>(&step) || typeid_cast<const OffsetStep *>(&step)
        || typeid_cast<const LimitByStep *>(&step) || typeid_cast<const NegativeLimitByStep *>(&step)
        || typeid_cast<const NegativeLimitStep *>(&step) || typeid_cast<const NegativeOffsetStep *>(&step)
        || typeid_cast<const FractionalLimitStep *>(&step) || typeid_cast<const FractionalOffsetStep *>(&step)
        || typeid_cast<const LimitRangeStep *>(&step);
}

/// Walk from the final `DISTINCT` towards the result. A consumer that needs the first rows rules
/// out aggregation even in force mode. A consumer that needs the whole input ends the search.
static bool consumersAllowAggregation(const Stack & stack, DistinctStep::Settings::AggregationMode mode)
{
    using Mode = DistinctStep::Settings::AggregationMode;
    if (mode == Mode::Disabled)
        return false;

    for (size_t i = stack.size() - 1; i > 0; --i)
    {
        const auto & parent = stack[i - 1];
        const auto & step = *parent.node->step;

        /// The traversal advances the parent before descending into the current input.
        const size_t input = parent.next_child - 1;
        if (consumesRowsByPosition(step))
            return false;

        if (const auto * aggregation = typeid_cast<const AggregatingStep *>(&step))
        {
            const auto & params = aggregation->getParams();

            /// `any` keeps reading rows for the existing groups.
            if (params.max_rows_to_group_by && params.group_by_overflow_mode == OverflowMode::BREAK)
                return false;
            if (!aggregation->inOrder())
                return true;
        }

        if (const auto * sorting = typeid_cast<const SortingStep *>(&step))
        {
            if (sorting->getSettings().size_limits.stopsOnOverflow())
                return false;

            /// A full sort on constant keys passes chunks through without buffering them.
            if (sorting->getType() == SortingStep::Type::Full
                && !sortDescriptionIsAllConstant(sorting->getSortDescription(), *sorting->getInputHeaders().front()))
                return true;
        }

        /// `PASTE JOIN` pairs rows by position. A distributed plan can still have a logical join.
        if (const auto * logical = typeid_cast<const JoinStepLogical *>(&step); logical && logical->getJoinOperator().kind == JoinKind::Paste)
            return false;

        if (const auto * join = typeid_cast<const JoinStep *>(&step))
        {
            const auto & table_join = join->getJoin()->getTableJoin();
            if (table_join.kind() == JoinKind::Paste)
                return false;

            /// Only the build input of a `FillRightFirst` join must finish before probing starts.
            if (input == (join->areInputsSwapped() ? 0u : 1u) && join->getJoin()->pipelineType() == JoinPipelineType::FillRightFirst)
                return !table_join.sizeLimits().stopsOnOverflow();
        }

        if (const auto * set = typeid_cast<const CreatingSetStep *>(&step))
            return !set->stopsOnOverflow();

        if (const auto * distinct = typeid_cast<const DistinctStep *>(&step))
        {
            if (distinct->getLimitHint() || distinct->getSettings().set_size_limits.stopsOnOverflow())
                return false;

            /// With only constant keys, the first nonempty chunk completes the set.
            if (!distinct->isDeduplicationSkipped()
                && calculateDistinctKeyColumnsPositions(*distinct->getInputHeaders().front(), distinct->getColumnNames()).empty())
                return false;
        }

        if (const auto * operation = typeid_cast<const IntersectOrExceptStep *>(&step))
        {
            if (input == 1)
                return true;

            /// An empty right input stops `INTERSECT` after the first chunk from the left.
            using Operator = IntersectOrExceptStep::Operator;
            if (operation->getOperator() == Operator::INTERSECT_ALL || operation->getOperator() == Operator::INTERSECT_DISTINCT)
                return false;
        }
    }

    return mode == Mode::Forced;
}

static bool hasIdenticalDuplicateColumns(const QueryPlan::Node & input)
{
    const auto * node = &input;
    while (typeid_cast<const DistinctStep *>(node->step.get()))
        node = node->children.front();

    const auto * expression = typeid_cast<const ExpressionStep *>(node->step.get());
    return expression && expression->hasIdenticalDuplicateOutputColumns();
}

bool canAggregateDistinct(const Stack & stack, const DistinctStep & distinct, const QueryPlanOptimizationSettings & settings)
{
    if (!consumersAllowAggregation(stack, distinct.getSettings().aggregation_mode))
        return false;

    /// A distributed `EXCEPT DISTINCT` join can become `RIGHT ANTI` when its fragment is optimized.
    /// It then emits each key once, so the worker can skip deduplication and its byte limit.
    if (settings.make_distributed_plan && distinct.deduplicatesExceptJoin())
        return false;

    const auto & limits = distinct.getSettings().set_size_limits;

    /// Aggregation's producers decide where to stop in `break` mode, whereas the final `DISTINCT`
    /// stops against a single global set. Retain that behavior when a stopping bound is configured.
    if (limits.stopsOnOverflow())
        return false;

    const auto header = distinct.getInputHeaders().front();
    const Names & distinct_columns = distinct.getColumnNames();
    const NameSet distinct_keys(distinct_columns.begin(), distinct_columns.end());

    /// Aggregation resolves keys by name and reconstructs their values. Duplicate names are safe
    /// only when the corresponding input columns are known to contain identical values.
    if (header->getNameSet().size() != header->columns() && !hasIdenticalDuplicateColumns(*stack.back().node->children.front()))
        return false;

    ColumnRawPtrs key_columns;
    key_columns.reserve(header->columns());
    for (const auto & column : *header)
    {
        if (isColumnConst(*column.column))
            continue;
        if (!distinct_columns.empty() && !distinct_keys.contains(column.name))
            return false;

        /// `DISTINCT` returns an input row. Aggregation reconstructs the key after normalizing
        /// negative zeros, so it can return `+0.0` even when the input contains only `-0.0`.
        if (hasTypeThatCanContainFloat(column.type))
            return false;

        key_columns.push_back(column.column.get());
    }

    /// With only constant keys, `DISTINCT` stops reading after the first nonempty chunk.
    if (key_columns.empty())
        return false;

    /// For keys such as arrays, `DISTINCT` stores only a 128-bit hash. Aggregation would
    /// have to keep the entire key for each group to reconstruct the output.
    Sizes key_sizes;
    return SetVariants::chooseMethod(key_columns, key_sizes) != SetVariants::Type::hashed;
}

static QueryPlanStepPtr makeDistinctAggregationStep(
    const DistinctStep & distinct, const Names & keys, size_t num_streams, const BuildQueryPipelineSettings & settings)
{
    const auto & distinct_settings = distinct.getSettings();
    const auto & limits = distinct_settings.set_size_limits;
    const size_t external_threshold = distinct_settings.getExternalThreshold();

    /// Keep the subquery's file settings. The aggregator attaches its own spill metrics.
    TemporaryDataOnDiskScopePtr tmp_data;
    if (external_threshold || settings.isSchedulerSpillingEnabled())
        tmp_data = distinct_settings.createTemporaryDataScope(settings, {});

    const auto & aggregation_settings = settings.distinct_aggregation_settings;
    Aggregator::Params params(
        keys,
        AggregateDescriptions{},
        /*overflow_row=*/false,
        limits.max_rows,
        limits.overflow_mode,
        aggregation_settings.group_by_two_level_threshold,
        aggregation_settings.group_by_two_level_threshold_bytes,
        external_threshold,
        GroupLimitParams::spillFloor(external_threshold, num_streams),
        /*empty_result_for_aggregation_by_empty_set=*/true,
        std::move(tmp_data),
        /*max_threads=*/0,
        distinct_settings.min_free_disk_space,
        /*compile_aggregate_expressions=*/false,
        /*min_count_to_compile_aggregate_expression=*/0,
        distinct_settings.max_block_size,
        aggregation_settings.enable_prefetch,
        /*only_merge=*/false,
        /*optimize_group_by_constant_keys=*/false,
        aggregation_settings.min_hit_rate_to_use_consecutive_keys_optimization,
        StatsCollectingParams{},
        /*enable_producing_buckets_out_of_order_in_aggregation=*/true,
        aggregation_settings.enable_parallel_single_level_merge,
        aggregation_settings.enable_parallel_single_level_merge_by_index,
        aggregation_settings.enable_packed_string_keys,
        aggregation_settings.enable_fixed_and_packed_string_keys,
        aggregation_settings.enable_adaptive_aggregator,
        aggregation_settings.adaptive_aggregator_freeze_threshold,
        aggregation_settings.adaptive_aggregator_freeze_threshold_bytes,
        aggregation_settings.adaptive_aggregator_disable_thaw,
        /*adaptive_aggregator_combine_arg_min_max=*/false,
        aggregation_settings.use_aggregation_memory_tracker);
    params.max_bytes_to_group_by = limits.max_bytes;
    params.for_distinct = true;

    auto aggregation = std::make_unique<AggregatingStep>(
        distinct.getInputHeaders().front(),
        std::move(params),
        GroupingSetsParamsList{},
        /*final=*/true,
        distinct_settings.max_block_size,
        /*aggregation_in_order_max_block_bytes=*/0,
        /*merge_threads=*/0,
        /*temporary_data_merge_threads=*/0,
        /*storage_has_evenly_distributed_read=*/false,
        /*group_by_use_nulls=*/false,
        SortDescription{},
        SortDescription{},
        /*should_produce_results_in_order_of_bucket_number=*/false,
        /*memory_bound_merging_of_aggregation_results_enabled=*/false,
        /*explicit_sorting_required_for_aggregation_in_order=*/false);
    aggregation->setStepDescription("DISTINCT");
    return aggregation;
}

QueryPlan::Node & tryConvertDistinctToAggregation(
    QueryPlan::Node & node, QueryPlan::Nodes & nodes, const BuildQueryPipelineSettings & settings, const QueryPipelineBuilder & input)
{
    const auto * distinct = typeid_cast<const DistinctStep *>(node.step.get());
    if (!distinct || !distinct->isAggregationCandidate())
        return node;

    /// A source that never ends would make aggregation wait forever. `DISTINCT` also forwards
    /// totals and extremes, whereas aggregation discards them.
    if (input.isUnbounded() || input.hasTotals() || input.hasExtremes())
        return node;

    const auto header = distinct->getInputHeaders().front();
    Names keys;
    for (const auto & column : *header)
        if (!isColumnConst(*column.column))
            keys.push_back(column.name);

    const bool has_constants = keys.size() != header->columns();
    node.step = makeDistinctAggregationStep(*distinct, keys, input.getNumStreams(), settings);

    /// Constants do not participate in deduplication. Restore their values and positions after
    /// aggregation to preserve the output header, including its constant column representation.
    if (has_constants)
    {
        auto actions = ActionsDAG::makeConvertingActions(
            node.step->getOutputHeader()->getColumnsWithTypeAndName(),
            header->getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Name,
            /*context=*/nullptr,
            /*ignore_constant_values=*/true);
        makeExpressionNodeOnTopOf(node, std::move(actions), nodes);
    }

    chassert(blocksHaveEqualStructure(*node.step->getOutputHeader(), *header));
    return has_constants ? *node.children.front() : node;
}

}
