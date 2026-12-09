#include <Columns/ColumnConst.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/PreparedSets.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/InputSelectorStep.h>
#include <Processors/QueryPlan/JoinLazyColumnsStep.h>
#include <Processors/QueryPlan/LazilyReadFromMergeTree.h>
#include <Processors/QueryPlan/LazilyUnorderedReadFromMergeTree.h>
#include <Processors/QueryPlan/LazyFinalKeyAnalysisStep.h>
#include <Processors/QueryPlan/LazyReadReplacingFinalStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/PartsSplitter.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/Sources/LazyFinalSharedState.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/optimizePrewhere.h>
#include <Processors/QueryPlan/Optimizations/projectionsCommon.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/Transforms/LazyMaterializingTransform.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>

#include <functional>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace QueryPlanOptimizations
{

/// Clone only the filter computation sub-DAG from a larger DAG.
/// The result DAG has the filter column as an output plus all its inputs as pass-through outputs.
/// This avoids column renames or removals that the original DAG might do.
static ActionsDAG cloneFilterSubDAG(const ActionsDAG & dag, const String & filter_column_name)
{
    const auto * filter_node = &dag.findInOutputs(filter_column_name);
    auto sub_dag = ActionsDAG::cloneSubDAG({filter_node}, /*remove_aliases=*/ false);

    const auto * filter_output = sub_dag.getOutputs().front();
    for (const auto * input : sub_dag.getInputs())
        if (input != filter_output)
            sub_dag.getOutputs().push_back(input);

    return sub_dag;
}

/// Expose the given intermediate nodes (by result name) as outputs of `dag`, if present and not
/// already exposed. Used so that the set-building read's prewhere keeps the computed columns that
/// a WHERE `FilterStep` above the reading step consumes as inputs.
static void exposeNodesAsDAGOutputs(ActionsDAG & dag, const NameSet & names)
{
    if (names.empty())
        return;

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> outputs(dag.getOutputs().begin(), dag.getOutputs().end());
    for (const auto & node : dag.getNodes())
    {
        if (names.contains(node.result_name) && !outputs.contains(&node))
        {
            dag.getOutputs().push_back(&node);
            outputs.insert(&node);
        }
    }
}

/// Add a FilterStep that keeps only rows where is_deleted == 0.
/// If remove_is_deleted_column is true, the is_deleted column is also removed from output
/// (used when the column was added internally and not requested by the query).
static void addIsDeletedFilter(QueryPlan & plan, const String & is_deleted_column, const ContextPtr & context, bool remove_is_deleted_column)
{
    const auto & header = *plan.getCurrentHeader();

    ActionsDAG dag;

    /// Add columns before is_deleted as inputs/outputs to preserve column order.
    /// When is_deleted is kept (user requested it), we need explicit inputs
    /// for preceding columns so their order is maintained relative to is_deleted.
    const ActionsDAG::Node * col_node = nullptr;
    for (const auto & col : header)
    {
        if (col.name == is_deleted_column)
        {
            col_node = &dag.addInput(col.name, col.type);
            if (!remove_is_deleted_column)
                dag.getOutputs().push_back(col_node);
            break;
        }

        if (!remove_is_deleted_column)
        {
            const auto * input = &dag.addInput(col.name, col.type);
            dag.getOutputs().push_back(input);
        }
    }

    /// `createNonIntersectingPlan` must guarantee that `is_deleted_column` is in the
    /// upstream header. Throw rather than passing a null pointer to `addFunction` —
    /// any future regression in the upstream invariant should surface, not turn into UB.
    if (!col_node)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Lazy FINAL optimization: column `{}` is missing from the non-intersecting reading step header. "
            "This is a bug in `createNonIntersectingPlan`.",
            is_deleted_column);

    auto zero_type = std::make_shared<DataTypeUInt8>();
    auto zero_column = zero_type->createColumnConst(0, Field(UInt8(0)));
    const auto * zero_node = &dag.addColumn(std::move(zero_column), std::move(zero_type), "__is_deleted_zero");

    auto equals_func = FunctionFactory::instance().get("equals", context);
    const auto * filter_node = &dag.addFunction(equals_func, {col_node, zero_node}, "__is_deleted_filter");

    dag.getOutputs().push_back(filter_node);

    plan.addStep(std::make_unique<FilterStep>(
        plan.getCurrentHeader(), std::move(dag), "__is_deleted_filter", /*remove_filter_column=*/ true));
}

/// Ensure `column_name` (if present as a DAG input) is also exposed as a DAG output,
/// so that `ActionsDAG::updateHeader` does not erase it from the block.
/// Used by the lazy-FINAL non-intersecting plan to keep the `is_deleted` column
/// available for the downstream `is_deleted = 0` filter, even when prewhere/row-level
/// filter has consumed it.
static bool exposeInputAsDAGOutput(ActionsDAG & dag, const String & column_name)
{
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> outputs(dag.getOutputs().begin(), dag.getOutputs().end());
    bool added = false;
    for (const auto * input : dag.getInputs())
    {
        if (input->result_name == column_name && !outputs.contains(input))
        {
            dag.getOutputs().push_back(input);
            added = true;
            break;
        }
    }
    return added;
}

/// Create a non-FINAL ReadFromMergeTree plan for non-intersecting parts,
/// with optional is_deleted filter and WHERE filter applied.
/// Returns nullopt if PK analysis prunes all granules (nothing to read).
static std::optional<QueryPlan> createNonIntersectingPlan(
    RangesInDataParts parts,
    ReadFromMergeTree * reading_step,
    FilterStep * filter_step)
{
    const auto & data = reading_step->getMergeTreeData();
    const auto & merging_params = data.merging_params;
    const auto & context = reading_step->getContext();

    SelectQueryInfo non_final_query_info = reading_step->getQueryInfo();
    if (non_final_query_info.table_expression_modifiers)
        non_final_query_info.table_expression_modifiers->setHasFinal(false);

    auto columns = reading_step->getAllColumnNames();
    bool is_deleted_added = false;
    if (!merging_params.is_deleted_column.empty())
    {
        if (std::ranges::find(columns, merging_params.is_deleted_column) == columns.end())
        {
            columns.push_back(merging_params.is_deleted_column);
            is_deleted_added = true;
        }

        /// If the prewhere or row-level filter on the ORIGINAL (FINAL) reading step
        /// consumed `is_deleted` as an input but did not expose it as an output,
        /// the column is missing from the read step's output header. Two consequences
        /// for the non-intersecting plan we are about to build:
        ///   1. `addIsDeletedFilter` reads `is_deleted` from the read step's output,
        ///      so we must keep the column in the output of `non_final_reading`.
        ///   2. The non-intersecting plan is later unioned with the FINAL plan
        ///      (whose output also lacks `is_deleted` for the same prewhere reason).
        ///      To keep the two union branches header-compatible, `addIsDeletedFilter`
        ///      must then drop `is_deleted` from its output.
        ///
        /// Clone the filter info(s) before mutating to avoid affecting the original
        /// reading step's prewhere/row-level filter (shared via `getQueryInfo()`).
        const auto & original_output_header = reading_step->getOutputHeader();
        const bool is_deleted_in_original_output
            = original_output_header && original_output_header->has(merging_params.is_deleted_column);
        if (!is_deleted_in_original_output)
        {
            bool exposed = false;
            if (non_final_query_info.prewhere_info)
            {
                auto cloned_prewhere = std::make_shared<PrewhereInfo>(non_final_query_info.prewhere_info->clone());
                exposed |= exposeInputAsDAGOutput(cloned_prewhere->prewhere_actions, merging_params.is_deleted_column);
                non_final_query_info.prewhere_info = std::move(cloned_prewhere);
            }
            if (non_final_query_info.row_level_filter)
            {
                const auto & original = *non_final_query_info.row_level_filter;
                auto cloned_row_level = std::make_shared<FilterDAGInfo>();
                cloned_row_level->actions = original.actions.clone();
                cloned_row_level->column_name = original.column_name;
                cloned_row_level->do_remove_column = original.do_remove_column;
                exposed |= exposeInputAsDAGOutput(cloned_row_level->actions, merging_params.is_deleted_column);
                non_final_query_info.row_level_filter = std::move(cloned_row_level);
            }

            /// If we successfully re-exposed `is_deleted` in the prewhere/row-level
            /// filter outputs, the column will be present in `non_final_reading`'s
            /// output header. We must drop it again after `addIsDeletedFilter` has
            /// done its work, to keep header parity with the FINAL branch.
            if (exposed)
                is_deleted_added = true;
        }
    }

    auto non_final_reading = std::make_unique<ReadFromMergeTree>(
        std::make_shared<RangesInDataParts>(std::move(parts)),
        reading_step->getMutationsSnapshot(),
        columns,
        data,
        data.getSettings(),
        non_final_query_info,
        reading_step->getStorageSnapshot(),
        context,
        reading_step->getMaxBlockSize(),
        reading_step->getNumStreams(),
        getMaxAddedBlocks(reading_step),
        getLogger("optimizeLazyFinal"),
        nullptr,
        false);

    non_final_reading->disableQueryConditionCache();
    /// The parts keep their numbering, so the lazy read of the columns the read leaves out reads these rows as well.
    non_final_reading->shareLazyReadOf(*reading_step);
    /// The JOIN runtime filters were attached to the read before this optimization, see `collectAppliedJoinRuntimeFilters`.
    non_final_reading->copyJoinRuntimeFilterIndexAnalysisDescriptors(*reading_step);

    /// `optimizeReadInOrder` runs before this optimization and may have already opted the original
    /// read out of `PrefetchingConcatProcessor` (aggregation-, distinct- or `LIMIT BY`-in-order, or a
    /// residual filter above the read). The flag is a property of the plan around the read, not of
    /// `SelectQueryInfo`, so a freshly constructed step starts with it unset — carry it over,
    /// otherwise the replacement read would collapse the parallel streams the optimizer asked for.
    if (reading_step->getPreferMultipleStreams())
        non_final_reading->setPreferMultipleStreams();

    /// Likewise, `read_in_order_requested_by_plan_optimizer` is set by `requestReadingInOrder` on the
    /// original step, and the freshly constructed replacement starts with it unset. Carry it over so
    /// that a read the plan optimizer put in order stays eligible for `PrefetchingConcatProcessor`.
    if (reading_step->isReadInOrderRequestedByPlanOptimizer())
        non_final_reading->setReadInOrderRequestedByPlanOptimizer();

    non_final_reading->setQueryTaskSizeLimit(reading_step->getQueryTaskSizeLimit());

    /// The virtual-row conversion is another property installed by `optimizeReadInOrder` on the
    /// original read. Preserve it so that an inner `JOIN` read-in-order plan keeps the virtual rows
    /// used by the sorting step to select the next probe stream after filtering.
    non_final_reading->copyVirtualRowConversions(*reading_step);

    /// The synthetic step inherits the filter rewritten to `__text_index_*` virtual columns, but not the read tasks that produce them
    /// from the index.
    /// Copy them over, otherwise the filter drops every row.
    if (const IndexReadTasks & index_read_tasks = reading_step->getIndexReadTasks(); !index_read_tasks.empty())
        non_final_reading->setIndexReadTasks(index_read_tasks); // Pass by value

    if (filter_step)
        non_final_reading->addFilter(filter_step->getExpression().clone(), filter_step->getFilterColumnName());
    non_final_reading->SourceStepWithFilterBase::applyFilters();

    /// Skip if PK analysis prunes all granules — nothing to read.
    auto analysis = non_final_reading->selectRangesToRead();
    if (analysis && analysis->parts_with_ranges.empty())
        return std::nullopt;

    QueryPlan plan;
    plan.addStep(std::move(non_final_reading));

    if (!merging_params.is_deleted_column.empty())
        addIsDeletedFilter(plan, merging_params.is_deleted_column, context, is_deleted_added);

    return plan;
}

/// Lazy FINAL adds two reads to the query: the read that builds the set of keys, and the lazy read.
/// For a small read, normal FINAL is fast and these reads cost more than they save, at any selectivity
/// of the predicates. So do not build the set at all. The read is large enough if it has many rows
/// (the cost of the merge) or many bytes (the cost of the read of wide columns).
static bool isReadTooSmallForLazyFinal(
    const RangesInDataParts & parts,
    const ReadFromMergeTree & reading_step,
    const QueryPlanOptimizationSettings & optimization_settings)
{
    if (optimization_settings.min_rows_to_read_for_lazy_final == 0 || optimization_settings.min_bytes_to_read_for_lazy_final == 0)
        return false;

    size_t rows_to_read = 0;
    for (const auto & part : parts)
        rows_to_read += part.getRowsCount();

    if (rows_to_read >= optimization_settings.min_rows_to_read_for_lazy_final)
        return false;

    const size_t bytes_to_read = ReadFromMergeTree::estimateReadBytesByPartAverage(parts, reading_step.getAllColumnNames());
    if (bytes_to_read >= optimization_settings.min_bytes_to_read_for_lazy_final)
        return false;

    LOG_TRACE(getLogger("optimizeLazyFinal"),
        "Lazy FINAL disabled: the read is small: {} rows (minimum {}), estimated size {} (minimum {})",
        rows_to_read, optimization_settings.min_rows_to_read_for_lazy_final,
        ReadableSize(bytes_to_read), ReadableSize(optimization_settings.min_bytes_to_read_for_lazy_final));
    return true;
}

struct SplitResult
{
    std::unique_ptr<QueryPlan> non_intersecting_plan;
    /// Set when `optimizeLazyFinal` must stop right after the split: either the plan was replaced in-place
    /// (all parts non-intersecting), or lazy FINAL does not apply and the reading step was left untouched.
    bool fully_replaced = false;
};

/// Try to split parts into non-intersecting and intersecting by primary key.
/// If all parts are non-intersecting, replaces the plan node directly and returns fully_replaced=true.
/// Otherwise, if allow_partial_split is set, returns a plan for non-intersecting parts (or nullptr
/// if none), and updates the reading step's analyzed result to contain only intersecting parts;
/// if not set, leaves the reading step untouched and returns fully_replaced=true to stop.
static SplitResult trySplitNonIntersectingParts(
    ReadFromMergeTree * reading_step,
    ReadFromMergeTree::AnalysisResultPtr analyzed_result,
    FilterStep * filter_step,
    QueryPlan::Node * read_node,
    QueryPlan & query_plan,
    const QueryPlanOptimizationSettings & optimization_settings,
    bool allow_partial_split)
{
    const auto & metadata_snapshot = reading_step->getStorageMetadata();
    const auto & primary_key = metadata_snapshot->getPrimaryKey();
    const auto & sorting_key = metadata_snapshot->getSortingKey();

    if (!isSafePrimaryKey(primary_key))
        return {};

    bool in_reverse_order = false;
    if (!sorting_key.reverse_flags.empty())
    {
        size_t num_pk = primary_key.expression_list_ast->children.size();
        in_reverse_order = sorting_key.reverse_flags[0];
        for (size_t i = 1; i < num_pk && i < sorting_key.reverse_flags.size(); ++i)
        {
            if (in_reverse_order != sorting_key.reverse_flags[i])
                return {};
        }
    }

    auto split = splitPartsRanges(reading_step->getParts(), in_reverse_order, getLogger("optimizeLazyFinal"));

    if (split.intersecting_parts_ranges.empty())
    {
        /// All parts are non-intersecting — no FINAL needed at all.
        auto plan = createNonIntersectingPlan(
            std::move(split.non_intersecting_parts_ranges), reading_step, filter_step);

        if (!plan)
            return {};

        auto expected_header = reading_step->getOutputHeader();
        query_plan.replaceNodeWithPlan(read_node, std::move(*plan), expected_header);
        return {.non_intersecting_plan = nullptr, .fully_replaced = true};
    }

    /// The set/true-branch machinery built for intersecting parts reads through the lazy true-branch
    /// source, which cannot produce the `__text_index_*` virtual columns of a direct read from a text
    /// index. Leave the reading step untouched so the query falls back to a regular FINAL read.
    /// Must come before the `non_intersecting_parts_ranges.empty()` check to cover the all-intersecting case.
    if (!reading_step->getIndexReadTasks().empty())
        return {.non_intersecting_plan = nullptr, .fully_replaced = true};

    /// For queries that can stop reading early the set-building plan is a pessimization, and the
    /// partial split alone does not preserve the reading order; keep the regular FINAL read.
    if (!allow_partial_split)
        return {.non_intersecting_plan = nullptr, .fully_replaced = true};

    /// Lazy FINAL can apply only to the intersecting parts. If they are a small read, keep normal FINAL
    /// for the full read. This check must be before the reading step loses the non-intersecting parts.
    if (isReadTooSmallForLazyFinal(split.intersecting_parts_ranges, *reading_step, optimization_settings))
        return {.non_intersecting_plan = nullptr, .fully_replaced = true};

    if (split.non_intersecting_parts_ranges.empty())
        return {};

    /// Update the original reading step to only have intersecting parts.
    /// Adjust index_stats by subtracting the non-intersecting contribution,
    /// then add a NonIntersectingSplit entry showing the split.
    if (analyzed_result)
    {
        analyzed_result->parts_with_ranges = std::move(split.intersecting_parts_ranges);

        size_t intersecting_marks = 0;
        size_t intersecting_ranges = 0;
        size_t intersecting_rows = 0;
        for (const auto & part : analyzed_result->parts_with_ranges)
        {
            intersecting_marks += part.getMarksCount();
            intersecting_ranges += part.ranges.size();
            intersecting_rows += part.getRowsCount();
        }

        auto num_parts = analyzed_result->parts_with_ranges.size();
        analyzed_result->total_parts = num_parts;
        analyzed_result->parts_before_pk = num_parts;
        analyzed_result->selected_parts = num_parts;
        analyzed_result->selected_ranges = intersecting_ranges;
        analyzed_result->selected_marks = intersecting_marks;
        analyzed_result->selected_marks_pk = intersecting_marks;
        analyzed_result->total_marks_pk = intersecting_marks;
        analyzed_result->selected_rows = intersecting_rows;

        /// Add a new index entry for the non-intersecting split.
        /// Earlier entries keep their original numbers (which include non-intersecting parts).
        analyzed_result->index_stats.emplace_back(ReadFromMergeTree::IndexStat{
            .type = ReadFromMergeTree::IndexType::NonIntersectingSplit,
            .description = "Split non-intersecting parts for lazy FINAL",
            .num_parts_after = num_parts,
            .num_granules_after = intersecting_marks});

        reading_step->setAnalyzedResult(analyzed_result);
    }

    auto plan = createNonIntersectingPlan(
        std::move(split.non_intersecting_parts_ranges), reading_step, filter_step);

    if (!plan)
        return {};

    return {.non_intersecting_plan = std::make_unique<QueryPlan>(std::move(*plan))};
}

static constexpr auto filter_zero_column_name = "__lazy_final_filter_zero";

/// The same rule as for the arguments of `and` in `ExpressionActions`: the node has no function that is suitable
/// for short-circuit evaluation of arguments. Such a node is calculated for all rows there.
static bool isCheapForShortCircuitEvaluation(const ActionsDAG::Node * node)
{
    switch (node->type)
    {
        case ActionsDAG::ActionType::INPUT:
        case ActionsDAG::ActionType::COLUMN:
            return true;
        case ActionsDAG::ActionType::ALIAS:
            return isCheapForShortCircuitEvaluation(node->children.front());
        case ActionsDAG::ActionType::FUNCTION:
        {
            DataTypesWithConstInfo types;
            types.reserve(node->children.size());
            for (const auto * child : node->children)
                types.push_back({child->result_type, child->column != nullptr});

            return !node->function_base->isSuitableForShortCircuitArgumentsExecution(types)
                && std::ranges::all_of(node->children, isCheapForShortCircuitEvaluation);
        }
        default:
            return false;
    }
}

/// The lazy FINAL plan adds columns with internal names to the blocks that have the columns of the table,
/// and it finds the columns by name. A column of the table with such a name gives a wrong result.
static bool hasColumnWithInternalName(const ColumnsDescription & columns)
{
    static constexpr std::string_view internal_names[] = {"__sign_bit", "__shift_64", "__shift_1", "__lower_64_bits"};

    for (const auto & column : columns)
    {
        /// Also the names of the aggregate functions over the internal columns, e.g. `max(__lazy_final_tiebreaker)`.
        if (column.name.contains("__lazy_final_") || column.name.contains("__global_row_index"))
            return true;

        if (std::ranges::find(internal_names, column.name) != std::end(internal_names))
            return true;
    }

    return false;
}

/// Build the predicates of the query (the row policy, `PREWHERE` and `WHERE`) for `LazyFinalSharedState::filter`.
/// The predicates stay in the plan as well: this filter only lets the lazy FINAL plan drop rows earlier.
/// Returns null if a predicate cannot be calculated for the rows of the read of the sorting key.
///
/// The read applies the predicates in stages, and it can also calculate the conjuncts of one predicate in
/// separate steps. For a row that an earlier stage drops, a later predicate is not calculated, and so it cannot
/// throw an exception. `LazyFinalFilter` keeps this: there is one DAG for each conjunct of each predicate.
/// One conjunction of the stages does not keep it, e.g. `and` does not stop on NULL.
///
/// The read also does not fill a column of a later stage for such a row, but the read of the sorting key gets
/// all columns of the filter for all rows. So the read of a column that only a later stage uses must not
/// calculate anything, because a calculation can throw an exception:
/// - the column must not have a default expression (the read calculates it for a part without this column);
/// - each part of `parts` must have the column with the type of the table, or not have it (the read converts
///   a column that still has an old type, e.g. after `ALTER MODIFY COLUMN` with a mutation that did not finish);
/// - there must be no mutations and patch parts that the read applies on the fly.
///
/// The step that calculates several stages is not an `ExpressionStep`, so the aggregation over the sorting key
/// cannot use the order of the read through it. With `optimize_aggregation_in_order`, several stages are not used.
///
/// The order of the stages of one predicate: first the conjuncts that are cheap for short-circuit evaluation,
/// then the other conjuncts, both in the written order. The read calculates a conjunct that is not cheap only
/// for the rows that pass the conjuncts before it, and it can also calculate a cheap conjunct before it
/// (`short_circuit_function_evaluation_reorder_arguments`). With this order, a conjunct that is not cheap gets
/// only rows for which the read can calculate it. The order does not depend on the settings of short-circuit
/// evaluation.
static std::shared_ptr<const LazyFinalFilter> buildFilterForNewestRows(
    const ReadFromMergeTree & reading_step,
    const FilterStep * filter_step,
    const NameSet & filter_derived_inputs,
    const std::function<bool(const String &)> & is_storage_column,
    const RangesInDataParts & parts,
    bool aggregation_in_order,
    const ContextPtr & context)
{
    auto filter = std::make_shared<LazyFinalFilter>();
    const auto & columns = reading_step.getStorageMetadata()->getColumns();

    /// The columns that the stages added up to now calculate, and the storage columns that they read.
    NameSet calculated_columns;
    NameSet storage_columns;

    /// Returns true if the read of the column only takes the values from the parts.
    auto is_read_without_calculation = [&](const String & name)
    {
        const auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name);
        if (!column || columns.hasDefault(column->getNameInStorage()))
            return false;

        const auto mutations_snapshot = reading_step.getMutationsSnapshot();
        if (mutations_snapshot
            && (mutations_snapshot->hasDataMutations() || mutations_snapshot->hasMetadataMutations()
                || mutations_snapshot->hasPatchParts()))
            return false;

        for (const auto & part : parts)
        {
            const auto column_in_part = part.data_part->tryGetColumn(column->getNameInStorage());
            if (column_in_part && !column_in_part->type->equals(*column->getTypeInStorage()))
                return false;
        }

        return true;
    };

    /// `used_later` has the inputs of the next stages.
    /// False if the read with the predicates can fill the columns of the first stage only for a part of the rows.
    bool first_stage_reads_all_rows = true;

    /// The first output of `dag` is the predicate.
    auto add_stage = [&](ActionsDAG dag, const NameSet & used_later)
    {
        const auto * result = dag.getOutputs().front();

        if (!WhichDataType(removeLowCardinalityAndNullable(result->result_type)).isUInt8())
            return false;

        /// The calculated columns that a later stage uses, e.g. the predicate column itself in
        /// `PREWHERE flag = 1 WHERE flag = 1 AND x`. Other columns are not kept: a later stage can calculate
        /// a column with the same name.
        ActionsDAG::NodeRawConstPtrs outputs;
        for (const auto * output : dag.getOutputs())
        {
            if (output->type != ActionsDAG::ActionType::INPUT && used_later.contains(output->result_name))
                outputs.push_back(output);
        }

        auto zero_type = std::make_shared<DataTypeUInt8>();
        const auto * zero = &dag.addColumn(zero_type->createColumnConst(0, Field(UInt8(0))), zero_type, filter_zero_column_name);

        /// A filter drops a row with NULL.
        const auto * value = result;
        if (isNullableOrLowCardinalityNullable(value->result_type))
            value = &dag.addFunction(FunctionFactory::instance().get("ifNull", context), {value, zero}, {});

        /// The value is packed into an integer as one bit, so it must be 0 or 1 (a filter keeps a row with any value
        /// that is not zero), and exactly `UInt8`, e.g. not `LowCardinality(UInt8)`.
        value = &dag.addFunction(FunctionFactory::instance().get("notEquals", context), {value, zero}, {});
        if (!WhichDataType(value->result_type).isUInt8())
            value = &dag.addCast(*value, std::make_shared<DataTypeUInt8>(), {}, context);

        value = &dag.addAlias(*value, LazyFinalSharedState::filter_column_name);

        dag.getOutputs() = {value};
        dag.getOutputs().insert(dag.getOutputs().end(), outputs.begin(), outputs.end());
        dag.removeUnusedActions();

        /// The value is calculated for more rows than the result has, and the plan calculates the predicates
        /// one more time for the rows of the result.
        if (dag.hasArrayJoin() || dag.hasNonDeterministicOrStatefulFunctions())
            return false;

        const bool is_first_stage = filter->stages.empty();
        for (const auto * input : dag.getInputs())
        {
            const auto & name = input->result_name;
            if (!calculated_columns.contains(name))
            {
                if (!is_storage_column(name))
                    return false;

                if (storage_columns.insert(name).second)
                {
                    if ((!is_first_stage || !first_stage_reads_all_rows) && !is_read_without_calculation(name))
                        return false;

                    filter->storage_columns.push_back(name);
                }
            }

            /// Keep the columns for the next stages.
            dag.getOutputs().push_back(input);
        }

        for (const auto * output : outputs)
            calculated_columns.insert(output->result_name);

        filter->stages.push_back(std::move(dag));
        return true;
    };

    /// A stage, and true if a later stage can use the columns that this stage calculates.
    VectorWithMemoryTracking<std::pair<ActionsDAG, bool>> stages;

    /// The read calculates the conjuncts of one predicate in separate steps (`enable_multiple_prewhere_read_steps`),
    /// so there is one stage for each conjunct. The last one also calculates the columns of `exposed_names`:
    /// the rows that it gets are the rows for which the read calculates all conjuncts.
    auto add_predicate = [&](const ActionsDAG & actions, const String & column_name, const NameSet & exposed_names)
    {
        auto dag = cloneFilterSubDAG(actions, column_name);
        auto atoms = ActionsDAG::extractConjunctionAtomsInWrittenOrder(dag.getOutputs().front());

        const auto * first_written = atoms.front();
        std::ranges::stable_partition(atoms, isCheapForShortCircuitEvaluation);

        /// The read can fill the columns of the first conjunct for all rows only if this conjunct is the first
        /// in both orders.
        if (stages.empty() && atoms.front() != first_written)
            first_stage_reads_all_rows = false;

        for (size_t i = 0; i < atoms.size(); ++i)
        {
            const bool is_last = i + 1 == atoms.size();
            ActionsDAG::NodeRawConstPtrs outputs = {atoms[i]};
            if (is_last)
            {
                for (const auto & node : dag.getNodes())
                {
                    if (&node != atoms[i] && exposed_names.contains(node.result_name))
                        outputs.push_back(&node);
                }
            }

            stages.emplace_back(ActionsDAG::cloneSubDAG(outputs, /*remove_aliases=*/ false), is_last);
        }
    };

    const auto & query_info = reading_step.getQueryInfo();
    if (const auto & row_level_filter = query_info.row_level_filter)
        add_predicate(row_level_filter->actions, row_level_filter->column_name, filter_derived_inputs);
    if (const auto & prewhere_info = query_info.prewhere_info)
        add_predicate(prewhere_info->prewhere_actions, prewhere_info->prewhere_column_name, filter_derived_inputs);
    if (filter_step)
        add_predicate(filter_step->getExpression(), filter_step->getFilterColumnName(), {});

    if (stages.size() > 1 && aggregation_in_order)
        return nullptr;

    /// For each stage, the inputs of the stages after it.
    VectorWithMemoryTracking<NameSet> used_later(stages.size());
    for (size_t i = stages.size(); i > 1; --i)
    {
        used_later[i - 2] = used_later[i - 1];
        for (const auto * input : stages[i - 1].first.getInputs())
            used_later[i - 2].insert(input->result_name);
    }

    for (size_t i = 0; i < stages.size(); ++i)
    {
        if (!add_stage(std::move(stages[i].first), stages[i].second ? used_later[i] : NameSet{}))
            return nullptr;
    }

    if (filter->stages.empty())
        return nullptr;

    return filter;
}

void optimizeLazyFinal(const Stack & stack, QueryPlan & query_plan, QueryPlan::Nodes & nodes [[maybe_unused]], const QueryPlanOptimizationSettings & optimization_settings)
{
    /// Match ReadFromMergeTree at the bottom of the stack.
    /// This runs after optimizePrimaryKeyConditionAndLimit, so the WHERE filter
    /// is already pushed into the reading step for PK analysis.
    auto * read_node = stack.back().node;
    auto * reading_step = typeid_cast<ReadFromMergeTree *>(read_node->step.get());
    if (!reading_step)
        return;

    if (!reading_step->isQueryWithFinal())
        return;

    /// The reads built below do not keep the bucket ranges of a distributed read, so every bucket would return all rows.
    if (reading_step->getDistributedReadBucketCount() > 0)
        return;

    /// Only ReplacingMergeTree is supported.
    const auto & data = reading_step->getMergeTreeData();
    if (data.merging_params.mode != MergeTreeData::MergingParams::Replacing)
        return;

    if (hasColumnWithInternalName(reading_step->getStorageMetadata()->getColumns()))
        return;

    /// The steps above may rely on the reading step producing rows in the order of the
    /// sorting key, but the set-building replacement plan does not produce rows in any
    /// particular order. Besides, read-in-order queries can often stop early, while the
    /// set-building phase would read all filtered rows up front. Such queries may still
    /// use the full non-intersecting replacement, which preserves both the order and the
    /// early exit — the flag is checked before the partial split below.
    const bool reading_in_order = reading_step->readsInOrder();

    /// Skip if projection was applied. A non-null analysis result alone does not imply
    /// a projection: join-order estimation runs index analysis for join relations and
    /// memoizes the result (see estimateReadRowsCount in RelationStatisticsEstimator.cpp).
    if (auto analyzed = reading_step->getAnalyzedResult(); analyzed && analyzed->readFromProjection())
        return;

    /// Find a LIMIT that applies directly to the reading step's output (only Expression/Filter
    /// steps in between). Such a limit lets the query stop reading early, which the set-building
    /// phase would defeat. Any other step consumes the whole stream and stops the search.
    size_t limit_above_reading = 0;
    for (size_t j = stack.size() - 1; j > 0; --j)
    {
        const size_t i = j - 1;
        auto * step = stack[i].node->step.get();
        if (const auto * expression_step = typeid_cast<ExpressionStep *>(step))
        {
            /// arrayJoin changes the number of rows, a limit above it is not comparable to selected_rows.
            if (expression_step->getExpression().hasArrayJoin())
                break;
            continue;
        }
        if (const auto * filter_step_above = typeid_cast<FilterStep *>(step))
        {
            if (filter_step_above->getExpression().hasArrayJoin())
                break;
            continue;
        }
        /// DISTINCT stops reading as soon as its pushed-down limit hint of distinct rows is
        /// produced, so any non-zero hint means the query terminates reading early.
        if (const auto * distinct_step = typeid_cast<DistinctStep *>(step))
        {
            limit_above_reading = distinct_step->getLimitHint();
            break;
        }
        /// With always_read_till_end (e.g. exact_rows_before_limit or WITH TOTALS) the query
        /// reads the whole stream anyway, so the limit does not allow to stop reading early.
        if (const auto * limit_step = typeid_cast<LimitStep *>(step); limit_step && !limit_step->alwaysReadTillEnd())
            limit_above_reading = limit_step->getLimitWithOffset().value_or(std::numeric_limits<size_t>::max());
        break;
    }

    /// Check the immediate parent for a FilterStep or InputSelectorStep.
    FilterStep * filter_step = nullptr;
    if (stack.size() >= 2)
    {
        auto * parent_step = stack[stack.size() - 2].node->step.get();
        if (auto * f = typeid_cast<FilterStep *>(parent_step))
            filter_step = f;
        else if (typeid_cast<InputSelectorStep *>(parent_step))
            return; /// Already inside an InputSelectorStep — avoid infinite re-application.
    }

    /// We need either a filter or prewhere/row_policy to make this worthwhile.
    if (!filter_step && !reading_step->getPrewhereInfo() && !reading_step->getRowLevelFilter())
        return;

    /// The key set built below would skip rows that a stateful function sees before the filter.
    if ((filter_step && hasRowDependentFunctions(filter_step->getExpression())) || hasRowDependentFilters(*reading_step))
        return;

    const auto & metadata_snapshot = reading_step->getStorageMetadata();
    const auto & primary_key = metadata_snapshot->getPrimaryKey();

    /// Skip if primary key is empty (ORDER BY tuple()) — no PK columns to build a set from.
    if (primary_key.column_names.empty())
        return;

    /// Run early index analysis so the analyzed (PK-filtered) parts can be used
    /// both for the non-intersecting split and for the set/true-branch plans.
    /// The WHERE filter was already pushed by optimizePrimaryKeyConditionAndLimit,
    /// so selectRangesToRead uses the PK condition for index analysis.
    /// Reuse the partition/PK/index ranges memoized on `ReadFromMergeTree` by join-order
    /// estimation. This is an analysis-time range set, not an estimated join cardinality
    /// or a row count observed during execution. The PK conditions were pushed before that
    /// pass as well, so re-running the analysis would produce the same ranges.
    auto analyzed_result = reading_step->getAnalyzedResult();
    if (!analyzed_result)
        analyzed_result = reading_step->selectRangesToRead();
    if (reading_step->getParts().empty())
        return;

    /// A limit below the number of selected rows means the query is expected to finish early.
    const bool stops_reading_early = reading_in_order
        || (limit_above_reading && analyzed_result && limit_above_reading < analyzed_result->selected_rows);

    /// Split parts into non-intersecting (unique key ranges, no FINAL needed) and
    /// intersecting (overlapping, need FINAL). This avoids running the expensive
    /// aggregation-based FINAL on parts that have no duplicates.
    /// When all parts are non-intersecting, replaceNodeWithPlan is called inside
    /// and fully_replaced is set — in that case we're done.
    auto split_result = trySplitNonIntersectingParts(
        reading_step, analyzed_result, filter_step, read_node, query_plan, optimization_settings,
        /*allow_partial_split=*/ !stops_reading_early);

    if (split_result.fully_replaced)
        return;

    /// `trySplitNonIntersectingParts` can return before running these checks, e.g. for a `Nullable` key.
    if (stops_reading_early || !reading_step->getIndexReadTasks().empty())
        return;

    /// With a plan for the non-intersecting parts, the split made this check for the intersecting parts already.
    /// A return at this point would lose that plan, and the rows of the non-intersecting parts with it.
    if (!split_result.non_intersecting_plan && analyzed_result
        && isReadTooSmallForLazyFinal(analyzed_result->parts_with_ranges, *reading_step, optimization_settings))
        return;

    const auto & context = reading_step->getContext();
    const auto & storage_snapshot = reading_step->getStorageSnapshot();
    auto mutations_snapshot = reading_step->getMutationsSnapshot();
    auto max_block_numbers_to_read = getMaxAddedBlocks(reading_step);

    /// Use parts from the analyzed result (possibly narrowed to intersecting-only by the split).
    /// These are PK-filtered parts with narrowed mark ranges from selectRangesToRead.
    auto parts_for_set = std::make_shared<RangesInDataParts>(
        analyzed_result ? analyzed_result->parts_with_ranges : reading_step->getParts());

    /// Build the set for primary key columns only (PK is a prefix of sorting key;
    /// the remaining sorting key columns are useless for index analysis).
    SizeLimits set_size_limits(optimization_settings.max_rows_for_lazy_final, optimization_settings.max_bytes_for_lazy_final, OverflowMode::BREAK);
    /// This set selects FINAL winners by key identity, so a NULL key must equal itself here.
    const bool pk_has_nullable_column = std::any_of(
        primary_key.data_types.begin(),
        primary_key.data_types.end(),
        [](const auto & type) { return isNullableOrLowCardinalityNullable(type); });
    auto set = std::make_shared<Set>(set_size_limits, /*max_elements_to_fill=*/ 0, /*transform_null_in=*/ pk_has_nullable_column);
    set->setHeader(primary_key.sample_block.cloneWithColumns(primary_key.sample_block.cloneEmptyColumns()).getColumnsWithTypeAndName());
    set->fillSetElements();
    auto set_and_key = std::make_shared<SetAndKey>(SetAndKey{.key = "__lazy_final_set", .set = set, .external_table = nullptr});

    /// Use FutureSetFromStorage — the Set will be filled by CreatingSetStep before
    /// LazyFinalKeyAnalysisStep runs (they are in the same pipeline).
    /// Not mutable: the query owns this set, fills it once through the `CreatingSetStep` below, and
    /// nothing outside the query can reach it.
    auto future_set = std::make_shared<FutureSetFromStorage>(
        FutureSet::Hash{}, /*ast=*/ nullptr, set, /*storage_id=*/ std::nullopt, /*is_mutable_during_query_=*/ false);

    /// Build the set-building sub-plan: read columns needed for predicates
    /// (prewhere, row policy, filter) and primary key, then project to PK columns.

    const auto & primary_key_dag = primary_key.expression->getActionsDAG();

    /// Start with the original column set (covers prewhere, row policy, etc.),
    /// then append primary key source columns, filter input columns,
    /// and prewhere/row_policy input columns that might be missing.
    ///
    /// `set_columns` is the list of columns to read FROM STORAGE for the set-building
    /// `ReadFromMergeTree` (it is passed as `all_column_names`). It must contain only
    /// real storage columns/subcolumns: the `ReadFromMergeTree` constructor calls
    /// `StorageSnapshot::getSampleBlockForColumns` on it, which throws
    /// NOT_FOUND_COLUMN_IN_BLOCK for any name that is not a storage or virtual column.
    ///
    /// The `filter_step` above the reading step takes its inputs from the reading
    /// step's OUTPUT columns, which include columns PRODUCED by the reading step's
    /// prewhere (e.g. the computed `greaterOrEquals(42, id)` predicate, kept when the
    /// remaining WHERE conjunct references it) rather than read from storage. Such
    /// derived columns are regenerated by the cloned prewhere/row-level-filter on the
    /// set-building read, so they must not be requested from storage here. We only add
    /// a name to `set_columns` if the storage snapshot actually has it as a column or
    /// subcolumn, which is exactly the precondition `getSampleBlockForColumns` checks.
    const auto & set_columns_desc = storage_snapshot->metadata->getColumns();
    auto is_storage_column = [&](const String & name)
    {
        return set_columns_desc.hasColumnOrSubcolumn(GetColumnsOptions::All, name)
            || storage_snapshot->metadata->virtuals.has(name);
    };

    Names set_columns = reading_step->getAllColumnNames();
    {
        NameSet existing(set_columns.begin(), set_columns.end());

        auto add_columns = [&](const ActionsDAG & dag, bool storage_columns_only)
        {
            for (const auto * input : dag.getInputs())
            {
                /// Filter inputs may be derived columns produced by the reading step's
                /// prewhere/row-level-filter, not storage columns. Requesting those from
                /// storage would throw NOT_FOUND_COLUMN_IN_BLOCK, so skip non-storage names.
                if (storage_columns_only && !is_storage_column(input->result_name))
                    continue;
                if (existing.insert(input->result_name).second)
                    set_columns.push_back(input->result_name);
            }
        };

        add_columns(primary_key_dag, /*storage_columns_only=*/ false);
        if (filter_step)
            add_columns(filter_step->getExpression(), /*storage_columns_only=*/ true);
        if (const auto & prewhere = reading_step->getQueryInfo().prewhere_info)
            add_columns(prewhere->prewhere_actions, /*storage_columns_only=*/ false);
        if (const auto & row_filter = reading_step->getQueryInfo().row_level_filter)
            add_columns(row_filter->actions, /*storage_columns_only=*/ false);
    }

    /// Inspect the inputs of the WHERE `filter_step` we copy above the set-building read below.
    ///
    /// `filter_derived_inputs`: inputs PRODUCED by the reading step's prewhere/row-level-filter
    /// rather than read from storage (e.g. the computed `greaterOrEquals(42, id)` predicate). They
    /// were excluded from `set_columns` above (not storage columns), so the set-building read must
    /// expose them from its cloned prewhere/row-level-filter, else the copied WHERE cannot find them.
    ///
    /// `filter_all_inputs`: EVERY input the copied WHERE consumes (storage and derived). Used to
    /// decide whether the prewhere/row-level-filter column must be kept in the output: if the WHERE
    /// still consumes it we must not remove it. This is exactly the case `splitAndFillPrewhereInfo`
    /// handles by flipping `remove_prewhere_column` to false, and it includes the case where the
    /// pushed predicate is a plain storage column (e.g. `WHERE flag AND value != 7`), which is NOT
    /// in `filter_derived_inputs`.
    NameSet filter_derived_inputs;
    NameSet filter_all_inputs;
    if (filter_step)
    {
        for (const auto * input : filter_step->getExpression().getInputs())
        {
            filter_all_inputs.insert(input->result_name);
            if (!is_storage_column(input->result_name))
                filter_derived_inputs.insert(input->result_name);
        }
    }

    QueryPlan set_plan;

    {
        SelectQueryInfo set_query_info = reading_step->getQueryInfo();
        if (!set_query_info.table_expression_modifiers)
            return;
        /// Remove FINAL for the set-building read — we want all rows.
        set_query_info.table_expression_modifiers->setHasFinal(false);

        /// Fix prewhere/row_policy DAGs so they don't remove columns from output.
        /// Also expose the derived columns the WHERE filter consumes (see `filter_derived_inputs`),
        /// so the copied WHERE filter below finds its inputs in the reading step's output.
        if (set_query_info.prewhere_info)
        {
            set_query_info.prewhere_info = std::make_shared<PrewhereInfo>(set_query_info.prewhere_info->clone());
            set_query_info.prewhere_info->prewhere_actions = cloneFilterSubDAG(
                set_query_info.prewhere_info->prewhere_actions, set_query_info.prewhere_info->prewhere_column_name);
            exposeNodesAsDAGOutputs(set_query_info.prewhere_info->prewhere_actions, filter_derived_inputs);
            /// Keep the prewhere predicate column in the output when the copied WHERE filter still
            /// consumes it. `splitAndFillPrewhereInfo` flips `remove_prewhere_column` to false in the
            /// single-conjunct case where the residual WHERE references the pushed predicate; forcing
            /// removal here would erase that column and the WHERE could not resolve its input. Check
            /// ALL of the WHERE's inputs, not only derived ones: the pushed predicate can be a plain
            /// storage column (e.g. `WHERE flag AND value != 7`), which is not in `filter_derived_inputs`.
            set_query_info.prewhere_info->remove_prewhere_column
                = !filter_all_inputs.contains(set_query_info.prewhere_info->prewhere_column_name);
        }
        if (set_query_info.row_level_filter)
        {
            auto fixed = std::make_shared<FilterDAGInfo>();
            fixed->actions = cloneFilterSubDAG(set_query_info.row_level_filter->actions, set_query_info.row_level_filter->column_name);
            exposeNodesAsDAGOutputs(fixed->actions, filter_derived_inputs);
            fixed->column_name = set_query_info.row_level_filter->column_name;
            /// Same reasoning as `remove_prewhere_column` above: keep the row-level-filter column
            /// when the copied WHERE still consumes it, checking all of the WHERE's inputs.
            fixed->do_remove_column = !filter_all_inputs.contains(fixed->column_name);
            set_query_info.row_level_filter = std::move(fixed);
        }

        auto set_reading = std::make_unique<ReadFromMergeTree>(
            parts_for_set,
            mutations_snapshot,
            set_columns,
            data,
            data.getSettings(),
            set_query_info,
            storage_snapshot,
            context,
            reading_step->getMaxBlockSize(),
            reading_step->getNumStreams(),
            max_block_numbers_to_read,
            getLogger("optimizeLazyFinal"),
            /*analyzed_result_ptr=*/ nullptr,
            /*enable_parallel_reading=*/ false);

        /// This is an internal read — don't pollute or use the query condition cache.
        set_reading->disableQueryConditionCache();
        /// A granule that a JOIN runtime filter skips holds no row the join needs, so the set loses no key of such a row.
        set_reading->copyJoinRuntimeFilterIndexAnalysisDescriptors(*reading_step);

        /// Same as for `non_final_reading` above: preserve the `PrefetchingConcatProcessor` opt-out
        /// that `optimizeReadInOrder` has possibly already applied to the original read, and the
        /// fact that reading in order was requested by the plan optimizer.
        if (reading_step->getPreferMultipleStreams())
            set_reading->setPreferMultipleStreams();
        set_reading->setQueryTaskSizeLimit(reading_step->getQueryTaskSizeLimit());
        if (reading_step->isReadInOrderRequestedByPlanOptimizer())
            set_reading->setReadInOrderRequestedByPlanOptimizer();

        set_plan.addStep(std::move(set_reading));
    }

    /// Copy the filter on top if we have one.
    /// The original FilterStep DAG may rename columns (e.g. `value` → `__table1.value`),
    /// which we don't want. Extract just the filter computation via `cloneSubDAG`
    /// and add all inputs as pass-through outputs so columns flow through unchanged.
    if (filter_step)
    {
        const auto & filter_dag = filter_step->getExpression();
        const auto * filter_node = &filter_dag.findInOutputs(filter_step->getFilterColumnName());
        auto sub_dag = ActionsDAG::cloneSubDAG({filter_node}, /*remove_aliases=*/ false);

        /// Add all inputs as outputs so existing columns pass through.
        const auto * filter_output = sub_dag.getOutputs().front();
        for (const auto * input : sub_dag.getInputs())
            if (input != filter_output)
                sub_dag.getOutputs().push_back(input);

        set_plan.addStep(std::make_unique<FilterStep>(
            set_plan.getCurrentHeader(),
            std::move(sub_dag),
            filter_step->getFilterColumnName(),
            /*remove_filter_column=*/ true));
    }

    /// Compute primary key expression and project to PK columns only.
    /// Add all header columns as inputs so that unused ones are properly consumed
    /// and can be dropped by `removeUnusedColumns`.
    {
        auto dag = primary_key_dag.clone();
        NamesWithAliases projection;
        for (const auto & col : primary_key.column_names)
            projection.emplace_back(col, "");
        dag.project(projection);

        NameSet dag_inputs;
        for (const auto * input : dag.getInputs())
            dag_inputs.insert(input->result_name);
        for (const auto & col : *set_plan.getCurrentHeader())
            if (!dag_inputs.contains(col.name))
                dag.addInput(col.name, col.type);

        set_plan.addStep(std::make_unique<ExpressionStep>(set_plan.getCurrentHeader(), std::move(dag)));
    }

    /// CreatingSetStep fills the Set from the pipeline.
    /// Unlike the sets of `IN`, the set never spills to disk: it only serves index analysis, which needs its
    /// values, and its own BREAK-mode size limits above bound its memory.
    set_plan.addStep(std::make_unique<CreatingSetStep>(
        set_plan.getCurrentHeader(),
        set_and_key,
        SizeLimits{},
        nullptr,
        FutureSetSettings{}));

    /// The per-partition pre-deduplication for set builds (see `optimizeCreatingSetPerPartition`) is
    /// scoped to `IN (subquery)` set fills; this internal set build has its own BREAK-mode size limits
    /// above, so keep it out.
    auto set_plan_optimization_settings = optimization_settings;
    set_plan_optimization_settings.creating_set_partitions_independently = false;
    set_plan.optimize(set_plan_optimization_settings);

    /// Shared state between LazyFinalKeyAnalysisTransform and LazyReadReplacingFinalSource.
    auto shared_state = std::make_shared<LazyFinalSharedState>();
    shared_state->filter = buildFilterForNewestRows(
        *reading_step, filter_step, filter_derived_inputs, is_storage_column, *parts_for_set,
        optimization_settings.aggregation_in_order, context);

    /// Builds the ReadFromMergeTree step with IN-set filter, runs index analysis,
    /// checks if enough marks were filtered, and signals.
    auto analysis_step = std::make_unique<LazyFinalKeyAnalysisStep>(
        set_plan.getCurrentHeader(),
        future_set,
        shared_state,
        metadata_snapshot,
        mutations_snapshot,
        storage_snapshot,
        data.getSettings(),
        data,
        max_block_numbers_to_read,
        parts_for_set,
        context,
        optimization_settings.min_filtered_ratio_for_lazy_final);
    auto * analysis_step_ptr = analysis_step.get();
    set_plan.addStep(std::move(analysis_step));

    /// True branch (signal = set OK): LazyReadReplacingFinalSource + JoinLazyColumnsStep.
    QueryPlan true_plan;
    {
        true_plan.addStep(std::make_unique<LazyReadReplacingFinalStep>(
            metadata_snapshot,
            data,
            context,
            shared_state,
            analysis_step_ptr));

        auto lazy_materializing_rows = std::make_shared<LazyMaterializingRows>(*parts_for_set);

        /// Read all original columns lazily, plus columns needed by prewhere/row_policy
        /// which are applied as FilterSteps on top of the join.
        Names lazy_columns = reading_step->getAllColumnNames();
        {
            NameSet existing(lazy_columns.begin(), lazy_columns.end());
            const auto & qi = reading_step->getQueryInfo();
            if (const auto & prewhere = qi.prewhere_info)
                for (const auto * input : prewhere->prewhere_actions.getInputs())
                    if (existing.insert(input->result_name).second)
                        lazy_columns.push_back(input->result_name);
            if (const auto & row_filter = qi.row_level_filter)
                for (const auto * input : row_filter->actions.getInputs())
                    if (existing.insert(input->result_name).second)
                        lazy_columns.push_back(input->result_name);
        }
        auto lazy_header = std::make_shared<const Block>(
            storage_snapshot->getSampleBlockForColumns(lazy_columns));

        auto lazy_reading = std::make_unique<LazilyUnorderedReadFromMergeTree>(
            lazy_header,
            reading_step->getMaxBlockSize(),
            mutations_snapshot,
            storage_snapshot,
            data,
            context,
            data.getLogName());
        lazy_reading->setLazyMaterializingRows(lazy_materializing_rows);

        QueryPlan lazy_plan;
        lazy_plan.addStep(std::move(lazy_reading));

        auto join_lazy_columns = std::make_unique<JoinLazyColumnsStep>(
            true_plan.getCurrentHeader(), lazy_plan.getCurrentHeader(), lazy_materializing_rows);
        join_lazy_columns->setPassThrough(true);

        QueryPlanPtrs join_plans;
        join_plans.emplace_back(std::make_unique<QueryPlan>(std::move(true_plan)));
        join_plans.emplace_back(std::make_unique<QueryPlan>(std::move(lazy_plan)));
        true_plan = {};
        true_plan.unitePlans(std::move(join_lazy_columns), std::move(join_plans));

        /// Apply row policy and prewhere as FilterSteps on top.
        const auto & query_info = reading_step->getQueryInfo();
        if (const auto & row_level_filter = query_info.row_level_filter)
        {
            true_plan.addStep(std::make_unique<FilterStep>(
                true_plan.getCurrentHeader(),
                row_level_filter->actions.clone(),
                row_level_filter->column_name,
                row_level_filter->do_remove_column));
        }
        if (const auto & prewhere_info = query_info.prewhere_info)
        {
            true_plan.addStep(std::make_unique<FilterStep>(
                true_plan.getCurrentHeader(),
                prewhere_info->prewhere_actions.clone(),
                prewhere_info->prewhere_column_name,
                prewhere_info->remove_prewhere_column));
        }
    }

    /// False branch (no signal = set truncated): fallback to original reading step.
    /// The existing FilterStep (if any) stays above InputSelectorStep and applies to both branches.
    /// Save the expected header before moving the step out of the node.
    auto expected_header = reading_step->getOutputHeader();
    QueryPlan false_plan;
    false_plan.addStep(std::move(read_node->step));

    /// Ensure both branches produce the same header (column order may differ).
    auto false_header = false_plan.getCurrentHeader();
    auto true_header = true_plan.getCurrentHeader();
    if (!blocksHaveEqualStructure(*true_header, *false_header))
    {
        auto projection_dag = ActionsDAG::makeConvertingActions(
            true_header->getColumnsWithTypeAndName(),
            false_header->getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Name,
            nullptr);
        true_plan.addStep(std::make_unique<ExpressionStep>(true_header, std::move(projection_dag)));
    }

    /// Wire up: InputSelectorStep(signal=set_plan, true=true_plan, false=false_plan).
    auto input_selector = std::make_unique<InputSelectorStep>(
        set_plan.getCurrentHeader(), false_plan.getCurrentHeader());

    QueryPlan result_plan;
    QueryPlanPtrs selector_plans;
    selector_plans.emplace_back(std::make_unique<QueryPlan>(std::move(set_plan)));
    selector_plans.emplace_back(std::make_unique<QueryPlan>(std::move(true_plan)));
    selector_plans.emplace_back(std::make_unique<QueryPlan>(std::move(false_plan)));
    result_plan.unitePlans(std::move(input_selector), std::move(selector_plans));

    /// If we split non-intersecting parts, union them with the entire result.
    /// Both true and false branches now handle only intersecting parts.
    if (split_result.non_intersecting_plan)
    {
        auto union_step = std::make_unique<UnionStep>(
            SharedHeaders{result_plan.getCurrentHeader(), split_result.non_intersecting_plan->getCurrentHeader()});

        QueryPlan combined;
        QueryPlanPtrs union_plans;
        union_plans.emplace_back(std::make_unique<QueryPlan>(std::move(result_plan)));
        union_plans.emplace_back(std::move(split_result.non_intersecting_plan));
        combined.unitePlans(std::move(union_step), std::move(union_plans));
        result_plan = std::move(combined);
    }

    query_plan.replaceNodeWithPlan(read_node, std::move(result_plan), expected_header);
}

}
}
