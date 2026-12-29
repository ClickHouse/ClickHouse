#include <Processors/QueryPlan/Optimizations/RelationStatisticsEstimator.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <algorithm>

#include <Columns/ColumnConst.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/CommonSubplanReferenceStep.h>
#include <Processors/QueryPlan/CommonSubplanStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/ExtremesStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/FractionalLimitStep.h>
#include <Processors/QueryPlan/FractionalOffsetStep.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/LimitRangeStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/LogicalExchangeStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/NegativeLimitByStep.h>
#include <Processors/QueryPlan/NegativeLimitStep.h>
#include <Processors/QueryPlan/NegativeOffsetStep.h>
#include <Processors/QueryPlan/OffsetStep.h>
#include <Processors/QueryPlan/Optimizations/RelationStatisticsUtils.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/ReadFromMemoryStorageStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromObjectStorageStep.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Processors/QueryPlan/SaveSubqueryResultToBufferStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Storages/StorageMemory.h>
#include <Storages/StorageValues.h>
#include <Storages/IStorage.h>
#include <Processors/QueryPlan/StreamInQueryResultCacheStep.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/QueryPlan/WindowStep.h>
#include <QueryPipeline/SizeLimits.h>
#include <QueryPipeline/StreamLocalLimits.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/RPNBuilder.h>
#include <Storages/MergeTree/StreamFromMergeTree.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapSnapshot.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Common/StackWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>

namespace DB
{

namespace Setting
{
extern const SettingsBool use_statistics;
}

namespace QueryPlanOptimizations
{

namespace
{

/// The sizes of the arrays are unknown, so an array join is assumed to produce this many rows per input row.
constexpr Float64 array_join_rows_multiplier = 100;

/// The statistics of an aggregation with `aggregator_params` over `input_stats`: an `AggregatingStep`, or the
/// `MergingAggregatedStep` that finishes an aggregation split into partial ones.
RelationStats
estimateAggregatingStepStats(const Aggregator::Params & aggregator_params, bool is_grouping_sets, const RelationStats & input_stats)
{
    std::optional<Float64> total_number_of_distinct_values = 1;
    bool multiplies_clamped_ndv = false;
    RelationStats aggregation_stats;
    /// Carry imprecision and source from the input, or the annotation is lost for aggregation subqueries.
    aggregation_stats.imprecise_estimate = input_stats.imprecise_estimate;
    aggregation_stats.source = input_stats.source;
    for (const auto & key : aggregator_params.keys)
    {
        auto key_stats = input_stats.column_stats.find(key);
        if (key_stats == input_stats.column_stats.end())
        {
            /// Cannot calculate total number of groups if we don't know NDV of any of the aggregation columns.
            /// The estimate then falls back to the input row count (an over-count of groups), so it is no longer
            /// precise. Flag it and surface a missing-statistics source so the EXPLAIN label and the
            /// join-reordering diagnostic reflect that the fallback was caused by missing column statistics.
            total_number_of_distinct_values.reset();
            aggregation_stats.imprecise_estimate = true;
            if (aggregation_stats.source == RowEstimateSource::Statistics || aggregation_stats.source == RowEstimateSource::NoSource)
                aggregation_stats.source = RowEstimateSource::NoStatistics;
            continue;
        }

        multiplies_clamped_ndv |= key_stats->second.ndv_provenance.has(EstimatedRowCountClamp);
        ColumnStats grouping_key_stats = makeGroupingKeyStats(key_stats->second, input_stats);
        const UInt64 key_number_of_distinct_values = grouping_key_stats.num_distinct_values;
        aggregation_stats.column_stats.emplace(key, std::move(grouping_key_stats));

        /// For now assume that aggregation columns are independent, so multiply their NDVs
        if (total_number_of_distinct_values)
            *total_number_of_distinct_values *= static_cast<Float64>(key_number_of_distinct_values);
    }

    /// A global aggregation emits one row even on empty input by default.
    if (aggregator_params.keys.empty() && !is_grouping_sets && !aggregator_params.empty_result_for_aggregation_by_empty_set)
        aggregation_stats.estimated_rows = 1;
    else if (total_number_of_distinct_values && input_stats.estimated_rows)
        aggregation_stats.estimated_rows = toUInt64Saturating(std::min(*total_number_of_distinct_values, Float64(*input_stats.estimated_rows)));
    else
        aggregation_stats.estimated_rows = input_stats.estimated_rows;

    aggregation_stats.estimate_assumes_unique_key = input_stats.estimate_assumes_unique_key && !aggregator_params.keys.empty()
        && (aggregation_stats.estimated_rows == input_stats.estimated_rows || multiplies_clamped_ndv);

    /// Grouping sets and the overflow row of `WITH TOTALS` under `max_rows_to_group_by` add rows with default key
    /// values, which need not occur in the input.
    if (is_grouping_sets || aggregator_params.overflow_row)
    {
        aggregation_stats.addTransformation(Unmodeled);
        if (aggregation_stats.source == RowEstimateSource::PrimaryIndex)
            aggregation_stats.source = RowEstimateSource::NoStatistics;
    }

    /// `max_rows_to_group_by` with overflow mode ANY keeps the first keys seen and BREAK stops reading:
    /// either way the output keys are a subset of the input's.
    if (aggregator_params.max_rows_to_group_by && aggregator_params.group_by_overflow_mode != OverflowMode::THROW)
        aggregation_stats.addTransformation(RowSubset);

    /// Grouping keys used to come without a value range. They keep one only while it encloses the output keys, which
    /// the annotations above decide, so this comes after them.
    keepOnlyEnclosingValueRanges(aggregation_stats.column_stats);
    return aggregation_stats;
}

/// Raises a read with rows to 1 row and 1 value per column: 1% of `=` and the 10% guess of distinct values truncate to 0
/// on a table of a few rows, and the joins and aggregations above multiply them.
void floorReadWithRows(RelationProfile & profile)
{
    profile.rows = std::max<UInt64>(profile.rows, 1);
    for (auto & [_, column_stats] : profile.column_stats)
        column_stats.num_distinct_values = std::max<UInt64>(column_stats.num_distinct_values, 1);
}

/// A filter on the elements or on the output of an array join leaves its row count unknown unless the input is empty.
void forgetFilteredArrayJoinRows(RelationStats & stats)
{
    if (!stats.estimated_rows || *stats.estimated_rows == 0)
        return;
    stats.estimated_rows.reset();
    stats.imprecise_estimate = true;
    stats.rows_exact = false;
}

/// Applies `LIMIT limit OFFSET offset` to the row count of `stats` and returns whether the limit may drop rows.
/// Only an exact input row count proves that the limit keeps every row, or gives the exact output row count.
bool applyRowLimit(RelationStats & stats, UInt64 limit, UInt64 offset, bool with_ties)
{
    if (const auto input_rows = stats.exactRows())
    {
        if (offset == 0 && *input_rows <= limit)
            return false;
        /// `WITH TIES` can keep more than `limit` rows.
        if (!with_ties)
        {
            stats.estimated_rows = std::min(*input_rows - std::min(*input_rows, offset), limit);
            stats.estimate_assumes_unique_key = false;
            return true;
        }
    }
    if (!stats.estimated_rows || *stats.estimated_rows > limit)
    {
        stats.estimated_rows = limit;
        stats.estimate_assumes_unique_key = false;
        if (with_ties && stats.source == RowEstimateSource::PrimaryIndex)
            stats.source = RowEstimateSource::NoStatistics;
    }
    /// A limit without `WITH TIES` equal to the estimate bounds it, whatever join key was assumed unique.
    else if (!with_ties && *stats.estimated_rows == limit)
        stats.estimate_assumes_unique_key = false;
    stats.rows_exact = false;
    return true;
}

/// How `estimateUnaryStepStats` derives the statistics of a step from those of its only input.
enum class UnaryStepStatsKind : UInt8
{
    /// The step is not estimated.
    Unsupported,
    Limit,
    Expression,
    /// `ArrayJoinStep` or an `ExpressionStep` with `arrayJoin`.
    ArrayJoin,
    Filter,
    Aggregating,
    /// `MergingAggregatedStep`, which finishes an aggregation split into partial ones.
    MergingAggregated,
    Sorting,
    LogicalExchange,
    /// Passes its input rows and values through unchanged.
    PassThrough,
    /// Keeps the number of rows, but its effect on values is not modeled.
    UnmodeledRowPreserving,
};

UnaryStepStatsKind classifyUnaryStepStats(const IQueryPlanStep & step)
{
    if (typeid_cast<const LimitStep *>(&step))
        return UnaryStepStatsKind::Limit;
    if (typeid_cast<const ArrayJoinStep *>(&step))
        return UnaryStepStatsKind::ArrayJoin;

    /// `arrayJoin` changes the number of rows, so such an expression is estimated as an array join.
    if (const auto * expression_step = typeid_cast<const ExpressionStep *>(&step))
        return expression_step->getExpression().hasArrayJoin() ? UnaryStepStatsKind::ArrayJoin : UnaryStepStatsKind::Expression;

    if (typeid_cast<const FilterStep *>(&step))
        return UnaryStepStatsKind::Filter;
    if (typeid_cast<const AggregatingStep *>(&step))
        return UnaryStepStatsKind::Aggregating;
    if (typeid_cast<const MergingAggregatedStep *>(&step))
        return UnaryStepStatsKind::MergingAggregated;
    if (typeid_cast<const SortingStep *>(&step))
        return UnaryStepStatsKind::Sorting;
    if (dynamic_cast<const LogicalExchangeStep *>(&step))
        return UnaryStepStatsKind::LogicalExchange;

    /// These steps leave the rows and the existing columns unchanged: they tee their input to several consumers, copy it
    /// into a buffer or the query result cache, build a runtime filter or extremes from it, or append window columns.
    if (typeid_cast<const CommonSubplanStep *>(&step) || typeid_cast<const SaveSubqueryResultToBufferStep *>(&step)
        || typeid_cast<const StreamInQueryResultCacheStep *>(&step) || typeid_cast<const BuildRuntimeFilterStep *>(&step)
        || typeid_cast<const ExtremesStep *>(&step) || typeid_cast<const WindowStep *>(&step))
        return UnaryStepStatsKind::PassThrough;

    if (const auto * transform = dynamic_cast<const ITransformingStep *>(&step);
        transform && transform->getTransformTraits().preserves_number_of_rows)
        return UnaryStepStatsKind::UnmodeledRowPreserving;
    return UnaryStepStatsKind::Unsupported;
}

/// A runtime filter prunes nothing at plan time, so it must not count as a filter when estimating.
/// True for a `__applyFilter` call or an always-true `x = x`, an `and` of such predicates, or an `or`
/// with at least one such operand. Aliases are looked through.
bool prunesNothingAtPlanTime(const ActionsDAG::Node * node)
{
    if (!node)
        return false;

    if (node->type == ActionsDAG::ActionType::ALIAS && !node->children.empty())
        return prunesNothingAtPlanTime(node->children.front());

    if (node->type != ActionsDAG::ActionType::FUNCTION || !node->function_base)
        return false;

    const auto & function_name = node->function_base->getName();
    if (function_name == "__applyFilter" || isAlwaysTrueEquality(*node))
        return true;

    if (node->children.empty())
        return false;

    if (function_name == "and")
        return std::ranges::all_of(node->children, prunesNothingAtPlanTime);

    /// One operand passes every row at plan time, so the whole `or` does. `addNullBypassForAntiJoin`
    /// builds this form for `LEFT ANTI JOIN`: `__applyFilter(...) OR isNull(key)`.
    if (function_name == "or")
        return std::ranges::any_of(node->children, prunesNothingAtPlanTime);

    return false;
}

/// The input columns of `step` whose statistics give its `required_outputs` in `estimateUnaryStepStats`.
NameSet getRequiredInputColumns(const IQueryPlanStep & step, const NameSet & required_outputs)
{
    const ActionsDAG * actions = nullptr;
    if (const auto * expression_step = typeid_cast<const ExpressionStep *>(&step))
        actions = &expression_step->getExpression();
    else if (const auto * filter_step = typeid_cast<const FilterStep *>(&step))
        actions = &filter_step->getExpression();

    if (actions)
    {
        /// The input an output is traced to by `traceActionsDAGLineage`, walked only for the required outputs.
        NameSet required_inputs;
        for (const auto * output : actions->getOutputs())
        {
            if (!required_outputs.contains(output->result_name))
                continue;
            const ActionsDAG::Node * node = output;
            while (node->type != ActionsDAG::ActionType::INPUT && describeActionsDAGLineageHop(*node))
                node = node->children.front();
            if (node->type == ActionsDAG::ActionType::INPUT)
                required_inputs.insert(node->result_name);
        }
        return required_inputs;
    }

    /// The estimated rows of an aggregation multiply the distinct counts of all its keys.
    if (const auto * aggregating_step = typeid_cast<const AggregatingStep *>(&step))
    {
        const auto & keys = aggregating_step->getAggregatorParameters().keys;
        return NameSet(keys.begin(), keys.end());
    }
    if (const auto * merging_aggregated_step = typeid_cast<const MergingAggregatedStep *>(&step))
    {
        const auto & keys = merging_aggregated_step->getParams().keys;
        return NameSet(keys.begin(), keys.end());
    }

    /// The other steps keep the statistics of their input under the same names.
    return required_outputs;
}

void collectNodeNames(const ActionsDAG::Node * node, NameSet & names)
{
    if (!node)
        return;

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    StackWithMemoryTracking<const ActionsDAG::Node *> nodes_to_visit;
    nodes_to_visit.push(node);
    while (!nodes_to_visit.empty())
    {
        const auto * current = nodes_to_visit.top();
        nodes_to_visit.pop();
        if (!visited.insert(current).second)
            continue;
        names.insert(current->result_name);
        for (const auto * child : current->children)
            nodes_to_visit.push(child);
    }
}

/// The conditions on the rows of a read: the filter above it and the `PREWHERE`, as MergeTree estimates them, and the row policy.
std::vector<RPNBuilderTreeNode> getConditionsToEstimate(const SourceStepWithFilter & reading, const ActionsDAG::Node * filter) // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `ConditionSelectivityEstimator::estimateRelationProfile` takes std::vector
{
    std::vector<RPNBuilderTreeNode> conditions; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- returned to `estimateRelationProfile`, which takes std::vector
    auto add_condition = [&](const ActionsDAG::Node * condition)
    {
        if (condition && !prunesNothingAtPlanTime(condition))
            conditions.emplace_back(condition, reading.getContext());
    };
    add_condition(filter);
    if (const auto & prewhere_info = reading.getPrewhereInfo())
        add_condition(prewhere_info->prewhere_actions.tryFindInOutputs(prewhere_info->prewhere_column_name));
    if (const auto & row_level_filter = reading.getRowLevelFilter())
        add_condition(row_level_filter->actions.tryFindInOutputs(row_level_filter->column_name));
    return conditions;
}

}

std::optional<RelationStats> estimateUnaryStepStats(const IQueryPlanStep & step, RelationStats input_stats)
{
    switch (classifyUnaryStepStats(step))
    {
        case UnaryStepStatsKind::Limit:
        {
            const auto & limit_step = static_cast<const LimitStep &>(step);
            if (applyRowLimit(input_stats, limit_step.getLimit(), limit_step.getOffset(), limit_step.withTies()))
                input_stats.addTransformation(RowSubset);
            /// A limit used to erase the value ranges, also when it cannot drop a row. It keeps only enclosing ones.
            keepOnlyEnclosingValueRanges(input_stats.column_stats);
            return input_stats;
        }
        case UnaryStepStatsKind::Expression:
        {
            const auto & expression_step = static_cast<const ExpressionStep &>(step);
            remapColumnStats(input_stats.column_stats, expression_step.getExpression());
            return input_stats;
        }
        case UnaryStepStatsKind::ArrayJoin: {
            /// Only an exactly empty input gives an exact output: no rows.
            const bool is_exactly_empty = input_stats.exactRows() == 0;
            const auto * array_join_step = typeid_cast<const ArrayJoinStep *>(&step);
            if (array_join_step && array_join_step->hasElementFilter())
                forgetFilteredArrayJoinRows(input_stats);
            else if (input_stats.estimated_rows)
                input_stats.estimated_rows = toUInt64Saturating(Float64(*input_stats.estimated_rows) * array_join_rows_multiplier);
            input_stats.rows_exact = is_exactly_empty;
            /// The multiplier is a guess, so a count that was not derived from statistics is no longer one from the
            /// primary index, or of a known origin.
            if (!is_exactly_empty
                && (input_stats.source == RowEstimateSource::PrimaryIndex || input_stats.source == RowEstimateSource::NoSource))
                input_stats.source = RowEstimateSource::NoStatistics;

            /// Array-joined columns lose their statistics.
            if (array_join_step)
                for (const auto & column : array_join_step->getColumns())
                    input_stats.column_stats.erase(column);
            else
                remapColumnStats(input_stats.column_stats, static_cast<const ExpressionStep &>(step).getExpression());

            /// The other columns keep their values, but each row repeats once per array element, and unless the join is
            /// LEFT, rows with empty arrays are dropped: the distinct set and range can only shrink, and the distribution
            /// follows the array sizes.
            input_stats.addTransformation(RowSubset);
            return input_stats;
        }
        case UnaryStepStatsKind::Filter:
        {
            const auto & filter_step = static_cast<const FilterStep &>(step);
            remapColumnStats(input_stats.column_stats, filter_step.getExpression());
            input_stats.addTransformation(RowSubset);
            input_stats.rows_exact = false;
            return input_stats;
        }
        case UnaryStepStatsKind::Aggregating: {
            const auto & aggregating_step = static_cast<const AggregatingStep &>(step);
            return estimateAggregatingStepStats(aggregating_step.getAggregatorParameters(), aggregating_step.isGroupingSets(), input_stats);
        }
        case UnaryStepStatsKind::MergingAggregated: {
            /// It keeps the keys, the grouping sets and the limits of the aggregation it finishes (see
            /// `makeMergeOfPartialStates`), so its output is estimated like that of the aggregation.
            const auto & merging_aggregated_step = static_cast<const MergingAggregatedStep &>(step);
            return estimateAggregatingStepStats(merging_aggregated_step.getParams(), merging_aggregated_step.isGroupingSets(), input_stats);
        }
        case UnaryStepStatsKind::Sorting:
        {
            const auto & sorting_step = static_cast<const SortingStep &>(step);
            bool may_drop_rows
                = sorting_step.getLimit() && applyRowLimit(input_stats, sorting_step.getLimit(), /*offset=*/0, /*with_ties=*/false);
            /// With a non-throwing overflow mode, `max_rows_to_sort` and `max_bytes_to_sort` stop a sorting stream
            /// once it exceeds them, so even a sort without a limit can return an order-dependent part of its input.
            const auto & size_limits = sorting_step.getSettings().size_limits;
            if (size_limits.overflow_mode != OverflowMode::THROW && size_limits.hasLimits())
            {
                input_stats.rows_exact = false;
                may_drop_rows = true;
            }
            if (may_drop_rows)
                input_stats.addTransformation(RowSubset);
            /// A sort with a limit used to erase the value ranges, also when it cannot drop a row. It keeps only
            /// enclosing ones. A sort without a limit never erased them.
            if (sorting_step.getLimit())
                keepOnlyEnclosingValueRanges(input_stats.column_stats);
            return input_stats;
        }
        case UnaryStepStatsKind::LogicalExchange:
            /// Estimates must see through exchanges: they do not change rows or values, and an
            /// already-distributed subtree would otherwise report unknown cardinality, degrading
            /// broadcast-vs-shuffle and join order decisions. Runtime-filter transport sizes the
            /// exact phase from this estimate, and the build filter sits below the join shuffle, so
            /// the walk has to cross exchanges on every build.
            return input_stats;
        case UnaryStepStatsKind::PassThrough: return input_stats;
        case UnaryStepStatsKind::UnmodeledRowPreserving:
            /// Keeping the number of rows does not mean keeping the values. The steps known to pass values
            /// through are listed in `classifyUnaryStepStats`; anything else fails closed.
            input_stats.addTransformation(Unmodeled);
            return input_stats;
        case UnaryStepStatsKind::Unsupported:
            return std::nullopt;
    }
    UNREACHABLE();
}

namespace
{

/// Whether a read limit with a non-throwing overflow mode can end the read early instead of failing the
/// query. Row and byte limits, including the leaf ones, are checked against the progress of the whole query
/// and `max_execution_time` against the elapsed time, so the read can stop however few rows it selects.
/// These are the limits that the sources of the read enforce; leaf limits are set only on a leaf of a distributed
/// query (`distributed_depth > 0`).
bool mayStopReadingEarly(const SelectQueryInfo & query_info)
{
    if (!query_info.storage_limits)
        return false;
    return std::ranges::any_of(
        *query_info.storage_limits,
        [](const StorageLimits & limits)
        {
            const auto & local_limits = limits.local_limits;
            return (local_limits.size_limits.overflow_mode != OverflowMode::THROW && local_limits.size_limits.hasLimits())
                || (limits.leaf_limits.overflow_mode != OverflowMode::THROW && limits.leaf_limits.hasLimits())
                || (local_limits.timeout_overflow_mode != OverflowMode::THROW
                    && local_limits.speed_limits.max_execution_time.totalMicroseconds() != 0);
        });
}

/// What a read does to the rows and values that the statistics of its source describe. A filter step above the read
/// records its own row subset; it counts here only where the estimate of the read accounts for it.
struct ReadCoverage
{
    /// The read may return only some of the rows: it filters or limits them, skips deleted rows, or may stop early.
    bool may_drop_rows = false;
    /// The read may return values that the statistics did not measure.
    bool may_rewrite_values = false;
    /// The `n` of a top-K read (`ORDER BY ... LIMIT n`), see `mayDropRows`. The `__topKFilter` PREWHERE that a later
    /// optimization pass adds to such a read makes it drop rows as any predicate; the estimates for join planning
    /// are made before that.
    std::optional<UInt64> top_k_limit;

    /// Whether the read may return fewer rows than it selects. A top-K read keeps every row of the final top `n`:
    /// range analysis drops only granules and parts that cannot hold one, and a running boundary drops rows once `n`
    /// have been seen. So if nothing else drops rows, it keeps all `selected_rows` if there are at most `n`.
    [[nodiscard]] bool mayDropRows(UInt64 selected_rows) const { return may_drop_rows || (top_k_limit && selected_rows > *top_k_limit); }

    /// Records in the column statistics of `stats` what the read may drop or rewrite.
    void recordIn(RelationStats & stats, UInt64 selected_rows) const
    {
        if (mayDropRows(selected_rows))
            stats.addTransformation(RowSubset);
        if (may_rewrite_values)
            stats.addTransformation(Unmodeled);
    }
};

bool hasLightweightDeletedRows(const RangesInDataParts & parts)
{
    return std::ranges::any_of(
        parts,
        [](const RangesInDataPart & part)
        { return part.data_part->hasLightweightDelete() || (part.parent_part && part.parent_part->hasLightweightDelete()); });
}

/// Whether a `UNIQUE KEY` read drops rows of `parts` superseded by later inserts. It drops them through the delete
/// bitmaps of its snapshot; they are not `_row_exists` deletes and leave no mutation, but the part statistics still
/// cover them. The bitmap of each part is checked, as the reader does: the analysis has already resolved them to drop
/// fully dead granules, and the snapshot memoizes them for the read.
bool hasUniqueKeyDeletedRows(const ReadFromMergeTree & reading, const RangesInDataParts & parts)
{
    const auto * delete_bitmap_snapshot = tryGetDeleteBitmapSnapshot(*reading.getStorageSnapshot());
    return delete_bitmap_snapshot
        && std::ranges::any_of(
               parts, [&](const RangesInDataPart & part) { return !delete_bitmap_snapshot->bitmapAt(part.data_part->info)->empty(); });
}

/// Whether a metadata-only `RENAME COLUMN` / `DROP COLUMN` is pending for some of `parts`. Until it is materialized, the
/// statistics of a part stay keyed by its old column names, while the reader resolves a renamed column through
/// `AlterConversions`: after `DROP COLUMN a, RENAME COLUMN b TO a` the statistics found for `a` describe the dropped
/// column, not the old `b`. The snapshot can keep such a mutation after every part has materialized it, so the commands
/// still pending for each part are checked, as the reader does. A projection part has a fake data version, so its
/// parent decides.
bool hasPendingMetadataMutations(const ReadFromMergeTree & reading, const RangesInDataParts & parts)
{
    const auto mutations_snapshot = reading.getMutationsSnapshot();
    if (!mutations_snapshot || !mutations_snapshot->hasMetadataMutations())
        return false;
    return std::ranges::any_of(
        parts,
        [&](const RangesInDataPart & part)
        {
            const auto & data_part = part.parent_part ? part.parent_part : part.data_part;
            return std::ranges::any_of(
                mutations_snapshot->getOnFlyMutationCommandsForPart(data_part),
                [](const MutationCommand & command) { return AlterConversions::isSupportedMetadataMutation(command.type); });
        });
}

/// Mutations and patch parts applied on the fly can rewrite values and delete rows.
bool hasOnTheFlyDataChanges(const ReadFromMergeTree & reading)
{
    const auto mutations_snapshot = reading.getMutationsSnapshot();
    return mutations_snapshot
        && (mutations_snapshot->hasDataMutations() || mutations_snapshot->hasAlterMutations() || mutations_snapshot->hasPatchParts());
}

/// The coverage of a MergeTree read of `parts`. With `has_plan_time_filter`, the estimate accounts for a filter above
/// the read, so it describes a subset of the rows as well.
ReadCoverage analyzeReadCoverage(const ReadFromMergeTree & reading, const RangesInDataParts & parts, bool has_plan_time_filter)
{
    const auto & query_info = reading.getQueryInfo();
    const bool has_predicates = has_plan_time_filter || reading.getPrewhereInfo() || reading.getRowLevelFilter()
        || reading.getFilterActionsDAG() || reading.getDeferredPrewhereInfo() || reading.getDeferredRowLevelFilter();
    const bool has_row_selecting_modifiers = query_info.isFinal() || query_info.trivial_limit
        || (query_info.table_expression_modifiers && query_info.table_expression_modifiers->hasSampleSizeRatio())
        || reading.getVectorSearchParameters().has_value();
    /// A transaction snapshot is deliberately absent: the visible parts are the exact input of the read.
    const bool has_deleted_rows = hasLightweightDeletedRows(parts) || hasUniqueKeyDeletedRows(reading, parts);
    const bool has_on_the_fly_data_changes = hasOnTheFlyDataChanges(reading);

    return ReadCoverage{
        .may_drop_rows = has_predicates || has_row_selecting_modifiers || has_deleted_rows || has_on_the_fly_data_changes
            || mayStopReadingEarly(query_info),
        /// `FINAL` can synthesize values in `SummingMergeTree`, `AggregatingMergeTree` and `GraphiteMergeTree`; every
        /// `FINAL` read counts, so that new merge modes fail closed.
        .may_rewrite_values = has_on_the_fly_data_changes || query_info.isFinal()
            || reading.getMergeTreeData().hasEnabledMaskingPolicies(reading.getContext()) || hasPendingMetadataMutations(reading, parts),
        .top_k_limit
        = reading.isSelectedForTopKFilterOptimization() ? std::optional<UInt64>(reading.getTopKFilterInfo()->limit_n) : std::nullopt,
    };
}

/// Statistics of a node that is estimated without first estimating a child: a read step or an
/// already optimized logical join. Returns `std::nullopt` for every other step. For `filter_over_expressions`,
/// see `estimateRelationStatsUnderFilter`.
std::optional<RelationStats> estimateDirectRelationStats(
    QueryPlan::Node & node, const ActionsDAG::Node * filter, bool filter_over_expressions, RelationStatsOptions options)
{
    IQueryPlanStep * step = node.step.get();

    /// A stream selects its parts while it runs, so its number of rows is not known here.
    if (const auto * stream = typeid_cast<const StreamFromMergeTree *>(step))
    {
        return RelationStats{
            .estimated_rows = {},
            .table_name = stream->getStorageSnapshot()->storage.getStorageID().getTableName(),
            .imprecise_estimate = true,
            .source = RowEstimateSource::NoStatistics};
    }

    if (const auto * reading = typeid_cast<const ReadFromMergeTree *>(step))
    {
        String table_display_name = reading->getStorageID().getTableName();

        /// Analyze partition and primary-key ranges before estimating the relation so column
        /// statistics come only from parts that can satisfy the query. Reuse the result for
        /// the index-based fallback below.
        ReadFromMergeTree::AnalysisResultPtr analyzed_result = reading->getAnalyzedResult();
        if (!analyzed_result)
        {
            /// A read of the probe plan of automatic parallel replicas has no index conditions, and takes the
            /// analysis of its single-node read if that plan is chosen. Estimate from that analysis as well, or from
            /// the one the single-node estimate ran under a throwing read limit, which it does not keep as the read's,
            /// so that the probe chooses what the single-node plan chose. Without either, leave the read without an
            /// estimate rather than analyze it here, which would repeat the work and prune nothing.
            if (options.find_single_node_read && *options.find_single_node_read)
            {
                if (const auto * single_node_read = (*options.find_single_node_read)(*reading))
                {
                    analyzed_result = single_node_read->getAnalyzedResult();
                    if (!analyzed_result)
                        analyzed_result = single_node_read->getAnalyzedResultForEstimation();
                }
            }
            else if (options.analyze_reads)
            {
                /// Range analysis normally enforces throwing read limits and memoizes its result.
                /// At this stage, however, later planning may make the executed read exempt from those
                /// limits. In that case use an estimation-only analysis; execution will analyze again
                /// after its final read mode is known.
                if (reading->hasThrowingReadRowLimit())
                {
                    if (options.only_avg_bytes)
                        analyzed_result = reading->getAnalyzedResultForEstimation();
                    if (!analyzed_result)
                        analyzed_result = reading->selectRangesToReadForEstimation(/*allow_query_condition_cache_=*/true);
                }
                else
                    analyzed_result = reading->selectRangesToRead();
            }
        }

        /// An exact empty range selection proves that the relation is empty. Other empty
        /// analysis results can be placeholders for deferred work, so only propagate zero
        /// when `has_exact_ranges` is set.
        if (analyzed_result && analyzed_result->has_exact_ranges && analyzed_result->selected_rows == 0)
            return RelationStats{.estimated_rows = 0, .table_name = table_display_name, .rows_exact = true};

        /// A runtime filter prunes nothing at plan time, so it does not count as a filter for the estimate.
        const ActionsDAG::Node * plan_time_filter = prunesNothingAtPlanTime(filter) ? nullptr : filter;

        /// A PREWHERE that prunes nothing at plan time is likewise not a plan-time filter.
        const PrewhereInfoPtr prewhere_info = reading->getPrewhereInfo();
        const ActionsDAG::Node * prewhere_node = prewhere_info
            ? static_cast<const ActionsDAG::Node *>(prewhere_info->prewhere_actions.tryFindInOutputs(prewhere_info->prewhere_column_name))
            : nullptr;
        const bool has_prewhere_filter = prewhere_info && !prunesNothingAtPlanTime(prewhere_node);
        if (!has_prewhere_filter)
            prewhere_node = nullptr;

        bool is_filtered_by_index = false;
        if (analyzed_result)
        {
            UInt64 total_parts = 0;
            UInt64 total_granules = 0;
            for (const auto & idx_stat : analyzed_result->index_stats)
            {
                /// We expect the first element to be an index with None type, which is used to estimate the total amount of data in the table.
                /// Further index_stats are used to estimate amount of filtered data after applying the index.
                if (ReadFromMergeTree::IndexType::None == idx_stat.type)
                {
                    total_parts = idx_stat.num_parts_after;
                    total_granules = idx_stat.num_granules_after;
                    continue;
                }

                is_filtered_by_index = is_filtered_by_index || (total_parts && idx_stat.num_parts_after < total_parts)
                    || (total_granules && idx_stat.num_granules_after < total_granules);

                if (is_filtered_by_index)
                    break;
            }
        }
        const bool has_filter = plan_time_filter || has_prewhere_filter;

        /// Runtime-filter transport may raise its hard exact-phase row cap to this estimate. Under an
        /// unindexed plan-time filter, column statistics still produce a number, but it is only a guess
        /// and would override the exact limit from the settings. So the transport gets no estimate and
        /// keeps the settings geometry. Join-order estimation keeps using statistics.
        if (options.for_runtime_filter_transport && has_filter && !is_filtered_by_index)
        {
            return RelationStats{
                .estimated_rows = {},
                .table_name = table_display_name,
                .imprecise_estimate = true,
                .source = RowEstimateSource::NoStatistics};
        }

        const auto coverage = analyzeReadCoverage(
            *reading, analyzed_result ? analyzed_result->parts_with_ranges : reading->getParts(), plan_time_filter != nullptr);

        const bool use_statistics = reading->getContext()->getSettingsRef()[Setting::use_statistics];
        if (use_statistics)
        {
            Names statistics_columns = reading->getAllColumnNames();
            if (options.required_columns)
            {
                NameSet condition_columns;
                if (!options.only_avg_bytes)
                {
                    collectNodeNames(plan_time_filter, condition_columns);
                    collectNodeNames(prewhere_node, condition_columns);
                }
                std::erase_if(statistics_columns, [&](const String & column)
                {
                    return !options.required_columns->contains(column) && !condition_columns.contains(column);
                });
            }

            /// The rows of the read do not depend on which of its columns have statistics: a read of subcolumns of a
            /// `JSON` column only is estimated like a read that also takes a column with statistics.
            if (auto estimator = reading->getConditionSelectivityEstimator(
                    statistics_columns, analyzed_result, /*allow_without_column_statistics=*/ true))
            {
                auto relation_profile = estimator->estimateRelationProfile(reading->getStorageMetadata(), plan_time_filter, prewhere_node);
                RelationStats stats{
                    .estimated_rows = relation_profile.rows,
                    .column_stats = relation_profile.column_stats,
                    .table_name = table_display_name,
                    .rows_exact = !coverage.mayDropRows(relation_profile.rows),
                    .source = RowEstimateSource::Statistics};
                coverage.recordIn(stats, relation_profile.rows);
                LOG_TRACE(getLogger("optimizeJoin"), "estimate statistics {}", dumpRelationStatsForLogs(stats));
                return stats;
            }
        }
        if (auto stats_hint = parseTableStatsHint(reading->getContext(), table_display_name); !stats_hint.table_name.empty())
            return stats_hint;

        if (!analyzed_result)
            return RelationStats{
                .estimated_rows = {},
                .table_name = table_display_name,
                .imprecise_estimate = true,
                .source = RowEstimateSource::NoStatistics};

        /// If any conditions are pushed down to storage but not used in the index,
        /// we cannot precisely estimate the row count
        if (has_filter && !is_filtered_by_index)
            return RelationStats{
                .estimated_rows = {},
                .table_name = table_display_name,
                .imprecise_estimate = true,
                .source = RowEstimateSource::NoStatistics};

        return RelationStats{
            .estimated_rows = analyzed_result->selected_rows,
            .table_name = table_display_name,
            .imprecise_estimate = true,
            .rows_exact = !coverage.mayDropRows(analyzed_result->selected_rows),
            .source = RowEstimateSource::PrimaryIndex};
    }

    if (const auto * reading = typeid_cast<const ReadFromObjectStorageStep *>(step))
    {
        const auto estimate = reading->getOrCreateDataLakeReadEstimate();
        if (!estimate)
            return RelationStats{};

        /// No rows, as `RelationStats{}`, so the join order is the same; but the metadata was read, so it names the table
        /// and its source: `EXPLAIN` shows `t[no_stats~?]` and the data lake hint line lists it.
        RelationStats stats{
            .estimated_rows = {},
            .table_name = reading->getStorageID().getTableName(),
            .imprecise_estimate = true,
            .source = RowEstimateSource::DataLakeMetadata};
        if (!estimate->rows)
            return stats;
        const UInt64 rows = *estimate->rows;

        /// The manifest statistics describe every row of the remaining files, deleted rows included.
        const ReadCoverage coverage{
            .may_drop_rows = estimate->has_delete_files || reading->getFilterActionsDAG() || reading->getPrewhereInfo()
                || reading->getRowLevelFilter() || mayStopReadingEarly(reading->getQueryInfo()),
            .may_rewrite_values = false,
            .top_k_limit = std::nullopt};

        const auto conditions = getConditionsToEstimate(*reading, filter);
        if (conditions.empty() || rows == 0)
        {
            stats.estimated_rows = rows;
            if (estimate->estimator)
            {
                auto profile = estimate->estimator->estimateRelationProfile(reading->getStorageMetadata());
                if (rows != 0)
                    floorReadWithRows(profile);
                stats.column_stats = std::move(profile.column_stats);
                coverage.recordIn(stats, rows);
            }
            /// Without conditions, the rows of the remaining files, imprecise with delete files, also when they leave 0 rows.
            stats.imprecise_estimate = estimate->has_delete_files;
            return stats;
        }

        /// With `for_runtime_filter_transport` the rows size a sent runtime filter, so they must be an upper bound, not a guess.
        if (estimate->estimator && !options.for_runtime_filter_transport)
        {
            auto filtered = estimate->estimator->estimateRelationProfile(reading->getStorageMetadata(), conditions);
            floorReadWithRows(filtered);
            stats.estimated_rows = filtered.rows;
            stats.column_stats = std::move(filtered.column_stats);
            coverage.recordIn(stats, rows);
            return stats;
        }

        /// As for MergeTree without column statistics, conditions that pruned nothing give no estimate.
        if (!estimate->pruned_data_files)
            return stats;

        /// The remaining files bound the rows, as the selected parts bound a MergeTree read.
        stats.estimated_rows = rows;
        return stats;
    }

    if (const auto * reading = typeid_cast<const ReadFromMemoryStorageStep *>(step))
    {
        const auto & snapshot_data = assert_cast<const StorageMemory::SnapshotData &>(*reading->getStorageSnapshot()->data);
        UInt64 estimated_rows = snapshot_data.rows;
        String table_display_name = reading->getStorage()->getName();
        const bool rows_exact = !filter && !reading->getFilterActionsDAG() && !reading->getPrewhereInfo() && !reading->getRowLevelFilter()
            && !mayStopReadingEarly(reading->getQueryInfo())
            && reading->getStorage()->supportsTrivialCountOptimization(reading->getStorageSnapshot(), reading->getContext());
        return RelationStats{
            .estimated_rows = estimated_rows,
            .table_name = table_display_name,
            .rows_exact = rows_exact,
            .source = RowEstimateSource::Statistics};
    }

    /// The block of a `StorageValues`, e.g. the block inserted into the source table of a materialized view.
    /// The step applies no filter itself, so with a filter above it the row count is an upper bound.
    if (const auto * reading = typeid_cast<const ReadFromStorageStep *>(step))
    {
        /// `totalRows` of another storage can lock what the pipe of this step has locked already, as `StorageJoin` does.
        const auto * storage = typeid_cast<const StorageValues *>(reading->getStorage().get());
        if (!storage)
            return {};

        if (auto total_rows = storage->totalRows(reading->getContext()))
        {
            const bool rows_exact = !filter && !mayStopReadingEarly(reading->getQueryInfo());
            return RelationStats{
                .estimated_rows = *total_rows,
                .table_name = storage->getStorageID().getTableName(),
                .imprecise_estimate = !rows_exact,
                .rows_exact = rows_exact,
                .source = RowEstimateSource::Statistics};
        }
        return {};
    }

    /// We cannot do typeid_cast<const ReadFromSystemOneStep *>(step)
    /// since this is defined in clickhouse_storages_system module,
    /// which is not linked to current module
    if (step->getName() == "ReadFromSystemOne")
    {
        /// system.one always produces exactly one row - used to implement constant SELECTs like `SELECT 1`.
        return RelationStats{.estimated_rows = 1, .table_name = "system.one", .rows_exact = true};
    }

    /// Reads no rows, e.g. a `MergeTree` table without parts.
    if (typeid_cast<const ReadNothingStep *>(step))
        return RelationStats{.estimated_rows = 0, .table_name = {}, .rows_exact = true, .source = RowEstimateSource::Statistics};

    /// A join that has already been optimized enters its parent's join graph as a single relation,
    /// and the row count it settled on is the only estimate that relation has.
    if (const auto * join_step = typeid_cast<const JoinStepLogical *>(step); join_step && join_step->isOptimized())
    {
        /// The origin of a sub-join's estimate is not tracked (`NoSource`), so the parent graph does not
        /// re-report its tables as missing statistics; `imprecise_estimate` still records reliability.
        /// The name is already a chain of the sub-joins with their own estimates, so mark it composite
        /// to keep the parent from appending a second estimate to it.
        /// A plan-time filter above the join is not accounted for, so like a storage read with a filter
        /// it cannot use, the row count is then unknown. A runtime filter prunes nothing at plan time.
        const bool has_plan_time_filter = filter && !prunesNothingAtPlanTime(filter);
        /// The exception is a filter that is one more condition of the join: a filter directly above an inner `ALL`
        /// join, with at most expression steps in between. With the condition in `JOIN ON` the query returns the same
        /// rows, and there the join graph counts a condition it cannot estimate (anything but an equality between the
        /// sides) as keeping every row. So the join keeps its own estimate under such a filter, not reduced and marked
        /// imprecise. Without an estimate, the parent join cannot choose its build side by size.
        const auto & join_operator = join_step->getJoinOperator();
        const bool filter_is_join_condition = filter_over_expressions && join_operator.kind == JoinKind::Inner
            && join_operator.strictness == JoinStrictness::All && join_operator.set_operation == JoinSetOperation::None;
        /// The estimate is kept only if it is not already imprecise. Without column statistics an equi-join is
        /// estimated at its larger input, which can be far below the size of a many-to-many join, and the parent would
        /// then build its hash table from that join. Runtime-filter transport takes the estimate as a hard row cap, so
        /// it gets none under a filter.
        const bool keep_estimate_under_filter = !has_plan_time_filter
            || (filter_is_join_condition && !join_step->hasImpreciseEstimate() && !options.for_runtime_filter_transport);
        /// The same holds without a filter: the row count of a join of tables without column statistics is a guess. The
        /// parent must neither order its joins nor choose its build side by it, so the join has no row count for it.
        const bool keep_estimate = keep_estimate_under_filter && !join_step->isEstimatedWithoutStatistics();
        auto stats = RelationStats{
            .estimated_rows = keep_estimate ? join_step->getResultRowsEstimation() : std::nullopt,
            .column_stats = join_step->getResultColumnStats(),
            .table_name = join_step->getReadableRelationName(),
            .imprecise_estimate = has_plan_time_filter || join_step->hasImpreciseEstimate(),
            .composite = true,
            .estimate_assumes_unique_key = !has_plan_time_filter && join_step->estimateAssumesUniqueKey()};
        /// How a join transforms the column statistics of its inputs is not modeled.
        stats.addTransformation(Unmodeled);
        return stats;
    }

    return std::nullopt;
}

/// The statistics of the subtree rooted at `node` under `filter`, the predicate of a `FilterStep` above it, which the
/// estimate of a read or of a sub-join accounts for. The row estimate ignores a predicate that prunes nothing at plan
/// time (see `prunesNothingAtPlanTime`). The `FilterStep` itself records the row subset in the column statistics.
/// `filter_over_expressions` tells whether a sub-join at `node` can take `filter` as one of its own conditions. For
/// that, only expression steps may lie between `node` and the `FilterStep` of `filter`. For stacked filters, see below.
RelationStats estimateRelationStatsUnderFilter(
    QueryPlan::Node & node, const ActionsDAG::Node * filter, bool filter_over_expressions, RelationStatsOptions options)
{
    if (auto direct_stats = estimateDirectRelationStats(node, filter, filter_over_expressions, options))
        return std::move(*direct_stats);

    if (const auto * reference = typeid_cast<const CommonSubplanReferenceStep *>(node.step.get()))
        return estimateRelationStatsUnderFilter(
            *reference->getSubplanReferenceRoot(), filter, /*filter_over_expressions=*/false, options);

    const auto kind = classifyUnaryStepStats(*node.step);
    /// Unsupported steps must stop before their children are visited: the result is unknown anyway.
    if (node.children.size() != 1 || kind == UnaryStepStatsKind::Unsupported)
        return {};

    /// A filter above an array join can read its output, which the statistics of the input do not describe.
    const ActionsDAG::Node * child_filter = kind == UnaryStepStatsKind::ArrayJoin ? nullptr : filter;
    bool child_filter_over_expressions = filter_over_expressions && kind == UnaryStepStatsKind::Expression;
    if (const auto * filter_step = typeid_cast<const FilterStep *>(node.step.get()))
    {
        const auto & dag = filter_step->getExpression();
        child_filter = static_cast<const ActionsDAG::Node *>(dag.tryFindInOutputs(filter_step->getFilterColumnName()));
        /// From here down, this filter takes the place of `filter`. It does not count as a condition of a join below
        /// if the filter above it prunes rows at plan time and is not over expressions only: the join is then filtered
        /// by both, as by a `HAVING` above an aggregation and by this `WHERE`.
        child_filter_over_expressions = !filter || prunesNothingAtPlanTime(filter) || filter_over_expressions;
    }

    NameSet child_required_columns;
    if (options.required_columns)
    {
        child_required_columns = getRequiredInputColumns(*node.step, *options.required_columns);
        options.required_columns = &child_required_columns;
    }

    auto input_stats = estimateRelationStatsUnderFilter(*node.children.front(), child_filter, child_filter_over_expressions, options);
    auto stats = estimateUnaryStepStats(*node.step, std::move(input_stats));
    if (stats && kind == UnaryStepStatsKind::ArrayJoin && filter)
        forgetFilteredArrayJoinRows(*stats);
    return std::move(stats).value_or(RelationStats{});
}

}

RelationStats estimateReadRowsCount(QueryPlan::Node & node, RelationStatsOptions options)
{
    return estimateRelationStatsUnderFilter(node, /*filter=*/nullptr, /*filter_over_expressions=*/false, options);
}

namespace
{

/// The `ColumnConst` holding a column's value in every row (nullptr when unknown), or std::nullopt when not constant.
using ConstantValue = std::optional<ColumnPtr>;

/// Classifies each plan column and DAG node once: an output can depend on several columns that share inputs.
class ConstantColumnFinder
{
public:
    ConstantValue findConstantValue(const QueryPlan::Node & node, const String & column_name);

private:
    ConstantValue findStepConstant(const QueryPlan::Node & node, const String & column_name);
    ConstantValue findInputConstant(const QueryPlan::Node & node, const String & input_name);
    ConstantValue findPassedThroughConstant(const QueryPlan::Node & child, const ColumnWithTypeAndName & column);
    ConstantValue findExpressionConstant(const QueryPlan::Node & node, const ActionsDAG & actions, const String & column_name);
    ConstantValue findUnionConstant(const QueryPlan::Node & node, const Block & header, const String & column_name);
    bool isConstantNode(const QueryPlan::Node & node, const ActionsDAG::Node & dag_node);

    UnorderedMapWithMemoryTracking<const QueryPlan::Node *, UnorderedMapWithMemoryTracking<String, ConstantValue>> column_values;
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, bool> constant_dag_nodes;
};

ConstantValue ConstantColumnFinder::findConstantValue(const QueryPlan::Node & node, const String & column_name)
{
    if (auto it = column_values.find(&node); it != column_values.end())
    {
        if (auto value_it = it->second.find(column_name); value_it != it->second.end())
            return value_it->second;
    }
    auto value = findStepConstant(node, column_name);
    column_values[&node].emplace(column_name, value);
    return value;
}

ConstantValue ConstantColumnFinder::findInputConstant(const QueryPlan::Node & node, const String & input_name)
{
    if (node.children.size() != 1)
        return std::nullopt;
    return findConstantValue(*node.children.front(), input_name);
}

ConstantValue ConstantColumnFinder::findPassedThroughConstant(const QueryPlan::Node & child, const ColumnWithTypeAndName & column)
{
    const auto * child_column = child.step->getOutputHeader()->findByName(column.name);
    if (!child_column || !child_column->type->equals(*column.type))
        return std::nullopt;
    return findConstantValue(child, column.name);
}

/// A deterministic, stateless function of constants holds one value in every row.
bool ConstantColumnFinder::isConstantNode(const QueryPlan::Node & node, const ActionsDAG::Node & dag_node)
{
    if (auto it = constant_dag_nodes.find(&dag_node); it != constant_dag_nodes.end())
        return it->second;
    bool constant = false;
    if (dag_node.type == ActionsDAG::ActionType::COLUMN)
        constant = dag_node.column != nullptr;
    else if (dag_node.type == ActionsDAG::ActionType::INPUT)
        constant = findInputConstant(node, dag_node.result_name).has_value();
    else if (dag_node.type == ActionsDAG::ActionType::ALIAS)
        constant = isConstantNode(node, *dag_node.children.front());
    else if (dag_node.type == ActionsDAG::ActionType::FUNCTION)
        constant = dag_node.function_base && dag_node.function_base->isDeterministic() && !dag_node.function_base->isStateful()
            && !dag_node.children.empty()
            && std::ranges::all_of(dag_node.children, [&](const auto * child) { return isConstantNode(node, *child); });
    constant_dag_nodes.emplace(&dag_node, constant);
    return constant;
}

ConstantValue ConstantColumnFinder::findExpressionConstant(const QueryPlan::Node & node, const ActionsDAG & actions, const String & column_name)
{
    for (const auto * output : actions.getOutputs())
    {
        if (output->result_name != column_name)
            continue;

        const auto * source = output;
        while (true)
        {
            auto hop = describeActionsDAGLineageHop(*source);
            if (!hop || (hop->kind != ActionsDAGLineageKind::Identity && hop->kind != ActionsDAGLineageKind::ValuePreserving))
                break;
            source = source->children.front();
        }

        if (source->type == ActionsDAG::ActionType::COLUMN && source->column)
            return source->column;
        if (source->type == ActionsDAG::ActionType::INPUT)
        {
            if (auto value = findInputConstant(node, source->result_name))
                return value;
        }
        if (isConstantNode(node, *output))
            return ColumnPtr{};
    }
    return std::nullopt;
}

/// A column of a union is constant when it holds one value in every branch.
ConstantValue ConstantColumnFinder::findUnionConstant(const QueryPlan::Node & node, const Block & header, const String & column_name)
{
    for (size_t position = 0; position < header.columns(); ++position)
    {
        const auto & column = header.getByPosition(position);
        if (column.name != column_name || !column.type->isComparable())
            continue;

        ColumnPtr value;
        bool is_constant = !node.children.empty();
        for (size_t i = 0; i < node.children.size() && is_constant; ++i)
        {
            const auto & child = *node.children[i];
            const auto & child_header = *child.step->getOutputHeader();
            ConstantValue child_value;
            if (position < child_header.columns())
                child_value = findConstantValue(child, child_header.getByPosition(position).name);
            is_constant = child_value && *child_value
                && (!value || (value->structureEquals(**child_value) && value->compareAt(0, 0, **child_value, 1) == 0));
            if (is_constant)
                value = *child_value;
        }
        if (is_constant)
            return value;
    }
    return std::nullopt;
}

/// Steps that only reorder or select the rows of their single input.
bool keepsInputValues(const IQueryPlanStep & step)
{
    return typeid_cast<const SortingStep *>(&step) || typeid_cast<const DistinctStep *>(&step)
        || typeid_cast<const LimitStep *>(&step) || typeid_cast<const LimitByStep *>(&step)
        || typeid_cast<const LimitRangeStep *>(&step) || typeid_cast<const OffsetStep *>(&step)
        || typeid_cast<const FractionalLimitStep *>(&step) || typeid_cast<const FractionalOffsetStep *>(&step)
        || typeid_cast<const NegativeLimitStep *>(&step) || typeid_cast<const NegativeLimitByStep *>(&step)
        || typeid_cast<const NegativeOffsetStep *>(&step);
}

ConstantValue ConstantColumnFinder::findStepConstant(const QueryPlan::Node & node, const String & column_name)
{
    const IQueryPlanStep * step = node.step.get();
    const auto & header = *step->getOutputHeader();

    const auto * column = header.findByName(column_name);
    if (!column)
        return std::nullopt;
    if (column->column && isColumnConst(*column->column))
        return column->column;

    if (const auto * expression_step = typeid_cast<const ExpressionStep *>(step))
        return findExpressionConstant(node, expression_step->getExpression(), column_name);
    if (const auto * filter_step = typeid_cast<const FilterStep *>(step))
        return findExpressionConstant(node, filter_step->getExpression(), column_name);
    if (typeid_cast<const UnionStep *>(step))
        return findUnionConstant(node, header, column_name);
    if (const auto * aggregating_step = typeid_cast<const AggregatingStep *>(step))
    {
        const auto & keys = aggregating_step->getParams().keys;
        if (!aggregating_step->isGroupingSets() && node.children.size() == 1 && std::ranges::find(keys, column_name) != keys.end())
            return findConstantValue(*node.children.front(), column_name);
        return std::nullopt;
    }
    if (keepsInputValues(*step))
    {
        if (node.children.size() == 1)
            return findPassedThroughConstant(*node.children.front(), *column);
        return std::nullopt;
    }
    if (const auto * reference_step = typeid_cast<const CommonSubplanReferenceStep *>(step))
    {
        if (const auto * subplan_root = reference_step->getSubplanReferenceRoot())
            return findPassedThroughConstant(*subplan_root, *column);
        return std::nullopt;
    }
    if (const auto * join_step = typeid_cast<const JoinStepLogical *>(step))
    {
        /// The rows of a null-supplying side can hold NULL or default values.
        const auto kind = join_step->getJoinOperator().kind;
        const bool keeps_both_sides = kind == JoinKind::Inner || kind == JoinKind::Cross || kind == JoinKind::Comma;
        if (node.children.size() != 2)
            return std::nullopt;
        if (keeps_both_sides || kind == JoinKind::Left)
        {
            if (auto value = findPassedThroughConstant(*node.children[0], *column))
                return value;
        }
        if (keeps_both_sides || kind == JoinKind::Right)
            return findPassedThroughConstant(*node.children[1], *column);
    }
    return std::nullopt;
}

}

ConstantColumnLookup makeConstantColumnLookup()
{
    return [finder = std::make_shared<ConstantColumnFinder>()](const QueryPlan::Node & node, const String & column_name)
    {
        return finder->findConstantValue(node, column_name).has_value();
    };
}

NameSet getStringColumnNames(const Block & header)
{
    NameSet names;
    for (const auto & column : header)
        if (isString(removeNullable(removeLowCardinality(column.type))))
            names.insert(column.name);
    return names;
}
}
}
