#include <Columns/Collator.h>
#include <Core/Field.h>
#include <Core/SortDescription.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/hasNullable.h>
#include <Functions/IFunction.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/Transforms/PartialSortingTransform.h>
#include <Formats/FormatFilterInfo.h>
#include <Common/logger_useful.h>
#include <Common/SipHash.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/FunctionTopKFilter.h>

namespace DB::QueryPlanOptimizations
{

/// Resolve a column name through the DAG of an intermediate step (`Expression` or
/// `Filter`) between `Sort` and the reading step. Both steps build their output header
/// with `ActionsDAG::updateHeader`: a column present in the DAG outputs is produced by
/// the DAG, while a column not mentioned in the DAG at all passes through unchanged.
/// Follow `ALIAS` nodes from the output down to the underlying node to undo renames
/// (e.g. the analyzer's `__table1.time` -> `time`). Returns the column name at the
/// step's input, or `std::nullopt` when the column is computed by the step (a
/// `FUNCTION` node), in which case it cannot be mapped to a storage column.
static std::optional<String> resolveColumnThroughDAG(const ActionsDAG & dag, const String & name)
{
    const ActionsDAG::Node * node = dag.tryFindInOutputs(name);
    if (!node)
    {
        /// A column consumed as a DAG input but not re-output does not pass through
        /// (`updateHeader` removes it), so the name cannot come from below this step.
        for (const auto * input : dag.getInputs())
            if (input->result_name == name)
                return std::nullopt;

        return name;
    }

    while (node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.at(0);

    if (node->type != ActionsDAG::ActionType::INPUT)
        return std::nullopt;

    return node->result_name;
}

/// Top-K filtering skips source rows below the sort, so an expression that is lifted
/// above the sort by `tryExecuteFunctionsAfterSorting` must not be able to observe which
/// rows were skipped. Stateful functions (`rowNumberInAllBlocks`, `blockNumber`, ...) and
/// functions that are only deterministic within one scope of a query (`nowInBlock`, ...)
/// do observe it: they are evaluated per block over the stream that reaches them, so
/// pruning non-top-K rows changes their visible values. Functions with observable side
/// effects (`sleep`, ...) would run on a different set of rows as well. The same applies to
/// such functions inside lambda bodies (`arrayMap(x -> rowNumberInAllBlocks(), ...)`).
/// Mirrors `canReplayAfterLimit` in `optimizeLazyMaterialization.cpp`.
static bool canObserveOnlyTopKRows(const ActionsDAG & dag)
{
    auto is_row_sensitive = [](const IFunctionBase & function)
    {
        return function.isStateful() || !function.isDeterministicInScopeOfQuery() || function.hasObservableSideEffects();
    };

    for (const auto & node : dag.getNodes())
    {
        if (node.type == ActionsDAG::ActionType::FUNCTION && is_row_sensitive(*node.function_base))
            return false;

        /// A lambda keeps its body in an inner DAG (or, when constant-folded, in a `ColumnFunction`
        /// of a `COLUMN` node) that `getNodes` does not reach.
        if (ActionsDAG::hasUnsafeHiddenLambdaBody(node, is_row_sensitive))
            return false;
    }

    return true;
}

bool dependsOnItsBlock(const ActionsDAG & actions)
{
    return actions.hasBlockDependentFunctions() || actions.hasNonDeterministicOrStatefulFunctions();
}

/// `dependsOnItsBlock`, and also functions with observable side effects (`sleepEachRow`, ...): the top-K
/// threshold filter changes the set of rows they are evaluated on. Kept separate from `dependsOnItsBlock`,
/// which the filter push-down uses as well, where such a conjunct may still move below an aggregation.
static bool isSensitiveToTopKFilter(const ActionsDAG & actions)
{
    return dependsOnItsBlock(actions) || isSensitiveToEvaluationCount(actions);
}

/// A deterministic hash of the planning-time parameters of a TopK. The query condition cache keys
/// the entries written by TopK reads with it, so the same query reuses the cached decisions while a
/// different TopK (different `LIMIT`, sort column, direction, NULLS FIRST/LAST, collation, ...)
/// gets a fresh entry.
static UInt64 topKPlanHash(
    const String & sort_column_name,
    const DataTypePtr & sort_column_type,
    size_t num_sort_columns,
    size_t limit,
    const SortColumnDescription & sort_col_desc)
{
    SipHash hash;
    hash.update(sort_column_name);
    const String type_name = sort_column_type->getName();
    hash.update(type_name);
    hash.update(num_sort_columns);
    hash.update(limit);
    hash.update(sort_col_desc.direction);
    hash.update(sort_col_desc.nulls_direction);
    if (sort_col_desc.collator)
        hash.update(sort_col_desc.collator->getLocale());
    return hash.get64();
}

/// TopN dynamic filtering for sources that read data formats (e.g. Parquet files). There are no
/// marks or skip indexes here, so only the dynamic-filtering path applies, and it is delivered
/// through `FormatTopKFilterInfo` rather than an injected PREWHERE: the format appends the
/// threshold filter to its own filtering pipeline, and can additionally use the threshold to
/// skip whole row groups and pages by their statistics - which an opaque `__topKFilter` inside
/// a PREWHERE expression could never provide. The filter only ever removes rows that cannot
/// enter the top-K heap above, so it composes with any `WHERE` or `PREWHERE` the source already
/// has, in any order.
static size_t tryTopKForFormatSource(
    IQueryPlanStep * step,
    SortingStep * sorting_step,
    const ColumnWithTypeAndName & sort_column,
    const String & sort_column_name,
    const SortColumnDescription & sort_col_desc,
    size_t num_sort_columns,
    size_t limit,
    const Optimization::ExtraSettings & settings)
{
    auto * source_step = dynamic_cast<SourceStepWithFilterBase *>(step);
    if (!source_step)
        return 0;

    if (!settings.use_top_k_dynamic_filtering)
        return 0;

    /// A Field threshold loses the runtime type of a Dynamic, Variant or JSON value anywhere in the
    /// type, which their columns compare first.
    if (hasRuntimeTypedType(sort_column.type))
        return 0;

    /// `PartialSortingTransform` stops filtering rows by its own threshold once a tracker is set.
    bool filter_rows = true;
    if (!sort_column.type->haveMaximumSizeOfValue() && !settings.use_top_k_dynamic_filtering_for_variable_length_types)
    {
        if (!isString(removeNullable(removeLowCardinality(sort_column.type))) || sort_col_desc.collator
            || limit >= PartialSortingTransform::min_limit_for_partial_sort_optimization)
            return 0;
        filter_rows = false;
    }

    /// The resolved sort column must be one of the source's outputs with an unchanged type: the
    /// source compares its own column against thresholds the sorting transforms above produce
    /// from that very column.
    const auto * source_column = source_step->getOutputHeader()->findByName(sort_column_name);
    if (!source_column || !source_column->type->equals(*sort_column.type))
        return 0;

    /// Being in the output header is necessary but not sufficient: the source must physically
    /// read the column itself. `ReadFromFile` appends virtual columns (`_path`, `_file`, ...) and
    /// Hive partition columns after the format has read the file, so the format could never
    /// evaluate the threshold against them; the source decides from its format-facing header.
    if (!source_step->supportsTopKDynamicFilter(*source_column))
        return 0;

    if (!filter_rows && !source_step->supportsTopKStatisticsOnlyFilter())
        return 0;

    auto threshold_tracker = createTopKThresholdTracker(sort_col_desc, *sort_column.type);
    sorting_step->setTopKThresholdTracker(threshold_tracker);

    auto info = std::make_shared<FormatTopKFilterInfo>();
    info->column_name = sort_column_name;
    info->threshold_tracker = std::move(threshold_tracker);
    info->single_sort_column = num_sort_columns == 1;
    info->plan_hash = topKPlanHash(sort_column_name, sort_column.type, num_sort_columns, limit, sort_col_desc);
    info->filter_rows = filter_rows;
    source_step->setTopKFilter(std::move(info));

    return 0;
}

namespace
{

/// What the top-K rules need to know about a `MergeTree` read: a `ReadFromMergeTree`, or the read of a stateless worker.
struct TopKReadFacts
{
    bool is_final = false;
    /// The read returns the sort column as a stored column.
    bool returns_sort_column = false;
    /// A `minmax` index on the sort column that the read can use for the top-K.
    bool has_minmax_index = false;
    /// The index can also skip granules by the running threshold while reading, which needs the tracker.
    bool can_skip_granules_while_reading = false;
    /// The read is expected to be in the order of the sort column.
    bool expects_read_in_sort_order = false;
    PrewhereInfoPtr prewhere_info;
    FilterDAGInfoPtr row_level_filter;
};

struct TopKForRead
{
    TopKFilterInfo info;
    bool use_index = false;
    bool use_dynamic_filter = false;
};

}

/// Decides whether the `minmax` index and the `__topKFilter` serve the top-K of a `MergeTree` read. `has_filter_step` and
/// `steps_depend_on_block` describe the steps between the sort and the read. The tracker is created only for a read
/// in this process: neither it nor the filter can be serialized.
static std::optional<TopKForRead> prepareTopKForMergeTreeRead(
    const ColumnWithTypeAndName & sort_column,
    const SortColumnDescription & sort_col_desc,
    size_t num_sort_columns,
    size_t limit,
    bool has_filter_step,
    bool steps_depend_on_block,
    bool plan_will_be_shipped,
    const TopKReadFacts & facts,
    const Optimization::ExtraSettings & settings)
{
    /// FINAL queries deduplicate overlapping parts via merging sorted transforms
    /// (e.g. `ReplacingSortedTransform`, `CollapsingSortedTransform`) which require
    /// reading all matching rows in primary-key order to determine the winning row
    /// per key. Both the dynamic prewhere filter and minmax-based granule skipping
    /// can drop rows that are needed for correct deduplication, producing wrong
    /// results when these rows are duplicates of a row that survives the top-K.
    if (facts.is_final || !facts.returns_sort_column)
        return {};

    /// A row-level policy filter restricts the rows inside the reader just like a `WHERE` / `PREWHERE`,
    /// so it must count as a `where_clause` as well. Otherwise a query filtered only by a row policy leaves
    /// `where_clause == false`, `MergeTreeDataSelectExecutor` enables `perform_top_k_optimization` and narrows
    /// the read to the top-K marks before the policy runs: the policy then discards the rows in those marks
    /// and the query returns fewer rows than the `LIMIT` - or none at all - even though later marks hold rows
    /// the policy keeps.
    const bool where_clause = has_filter_step || facts.prewhere_info || facts.row_level_filter;

    /// The stamp of a plan shipped to workers serves only to select the top-K granules before the read is split, which
    /// a `WHERE` prevents. It would then only cost the read the query condition cache: its key is salted, or turned off
    /// by `use_query_condition_cache_for_top_k`. Each worker selects the index for its own top-K.
    if (plan_will_be_shipped && where_clause)
        return {};

    /// Both the read-time skip-index pruning (`TopKThresholdTracker` in `MergeTreeIndexReadResultPool`) and the
    /// `__topKFilter` drop rows before the `WHERE` / `PREWHERE` / row-level filter and the expressions below the
    /// sort see them, so a function sensitive to the evaluation count (`sleepEachRow`, `rowNumberInAllBlocks`, ...)
    /// there would be evaluated on a different set of rows. Refused before stamping: `applyParallelReplicas` keeps
    /// a stamped read local even if no filter is added later. `installTopKDynamicFilter` sees only the PREWHERE.
    if (steps_depend_on_block || (facts.prewhere_info && isSensitiveToTopKFilter(facts.prewhere_info->prewhere_actions))
        || (facts.row_level_filter && isSensitiveToTopKFilter(facts.row_level_filter->actions)))
        return {};

    /// The skip-index top-k path ranks granules via raw Field comparison
    /// (MinMaxGranuleItem::operator<) which does not respect nulls_direction
    /// or collation. Restrict it to types where raw Field ordering matches
    /// ORDER BY semantics: a float only under ASC NULLS LAST, where NaN ranks last as in Field.
    /// ReadFromMergeTree::buildIndexes repeats the check for a read published by dynamic filtering alone.
    const bool skip_index_type_eligible = sort_column.type->isValueRepresentedByNumber()
        && !sort_column.type->isNullable()
        && !sort_col_desc.collator
        && (!hasTypeThatCanContainFloat(sort_column.type) || (sort_col_desc.direction == 1 && sort_col_desc.nulls_direction == 1));

    const bool use_index = settings.use_skip_indexes_for_top_k && skip_index_type_eligible && facts.has_minmax_index;

    /// A Field threshold loses the runtime type of a Dynamic, Variant or JSON value anywhere in the
    /// type, which their columns compare first. Comparison functions also reject zero-sized tuples
    /// even though ORDER BY supports them. Skip the optimization for these types.
    ///
    /// For variable-length types (e.g. String, Array, Map, Tuple containing variable-length
    /// elements), the per-row threshold comparison cost can exceed its savings — most notably
    /// when the column's lex-min value dominates and few granules can be skipped. Gate that
    /// path behind an explicit opt-in. Nullable and Tuple of fixed-length types are still
    /// considered fixed-length (haveMaximumSizeOfValue forwards through them).
    const bool sort_column_is_variable_length = !sort_column.type->haveMaximumSizeOfValue();
    const bool single_string_sort_column = num_sort_columns == 1 && settings.use_top_k_dynamic_filtering_for_single_string_sort_column
        && isString(removeNullable(sort_column.type));
    const auto * sort_column_tuple_type = typeid_cast<const DataTypeTuple *>(sort_column.type.get());
    bool use_dynamic_filter = settings.use_top_k_dynamic_filtering && !plan_will_be_shipped
        && !hasRuntimeTypedType(sort_column.type)
        && (!sort_column_tuple_type || !sort_column_tuple_type->getElements().empty())
        && (!sort_column_is_variable_length || settings.use_top_k_dynamic_filtering_for_variable_length_types || single_string_sort_column);

    /// When read-in-order optimization is enabled and the sort column is a prefix
    /// of the storage's sorting key, the engine will read data in sorted order.
    /// TopK dynamic filtering is counterproductive in this case: once the threshold
    /// is established, the prewhere rejects all subsequent rows (they are beyond
    /// the threshold in sorted order), preventing the LIMIT from triggering early
    /// pipeline cancellation, and causing a full table scan instead.
    if (use_dynamic_filter && facts.expects_read_in_sort_order)
        use_dynamic_filter = false;

    if (!use_index && !use_dynamic_filter)
        return {};

    /// The threshold tracker is needed for dynamic mark skipping during reads
    /// (use_skip_indexes_on_data_read) or for the prewhere dynamic filter.
    /// Initial top-k mark selection (getTopKMarks) does not require it.
    TopKThresholdTrackerPtr threshold_tracker;
    if ((use_index && facts.can_skip_granules_while_reading && !plan_will_be_shipped) || use_dynamic_filter)
        threshold_tracker = createTopKThresholdTracker(sort_col_desc, *sort_column.type);

    ///TopKThresholdTracker acts as a link between 3 components
    ///                                MergeTreeReaderIndex::canSkipMark() (skip whole granule using minmax index)
    ///                                  /
    ///         PartialSortingTransform/MergeSortingTransform --> ("publish" threshold value as sorting progresses)
    ///                                  \
    ///                                __topKFilter() (Prewhere filtering)

    TopKFilterInfo info{sort_column.name, sort_column.type, num_sort_columns, limit, sort_col_desc.direction, where_clause, threshold_tracker, /*condition_hash=*/ 0, /*dynamic_filter_pending=*/ use_dynamic_filter};
    if (use_dynamic_filter && single_string_sort_column)
        info.rows_equal_to_threshold_dropped = std::make_shared<std::atomic<bool>>(false);

    /// Used by `updateQueryConditionCache` to partition QCC entries by TopK plan.
    info.condition_hash = topKPlanHash(info.column_name, info.data_type, info.num_sort_columns, info.limit_n, sort_col_desc);

    return TopKForRead{std::move(info), use_index, use_dynamic_filter};
}

/// `buildTopKDynamicFilterPrewhere` for a read that produces `header`; null if a new name clashes with a column of the read.
static PrewhereInfoPtr buildTopKDynamicFilterPrewhereForRead(
    const PrewhereInfoPtr & existing_prewhere_info, const TopKFilterInfo & top_k_filter_info, const Block & header)
{
    auto prewhere_info = buildTopKDynamicFilterPrewhere(existing_prewhere_info, top_k_filter_info);
    if (!prewhere_info)
        return nullptr;

    /// The reader resolves the prewhere column by name and then removes it, so the name must not be one the read produces.
    if (header.has(prewhere_info->prewhere_column_name))
        return nullptr;

    /// Nor the threshold filter's: the reader does not read a column after PREWHERE when a PREWHERE step
    /// computes a node of the same name.
    for (const auto & dag_node : prewhere_info->prewhere_actions.getNodes())
        if (dag_node.type == ActionsDAG::ActionType::FUNCTION && dag_node.function_base
            && dag_node.function_base->getName() == "__topKFilter" && header.has(dag_node.result_name))
            return nullptr;

    return prewhere_info;
}

size_t tryOptimizeTopK(QueryPlan::Node * parent_node, QueryPlan::Nodes & /*nodes*/, const Optimization::ExtraSettings & settings)
{
    /// The dynamic-filtering path injects an internal `__topKFilter` function that
    /// is created on demand with a runtime threshold tracker and is not registered
    /// in `FunctionFactory`. The skip-index-on-data-read path likewise relies on a
    /// `TopKThresholdTracker` shared between `SortingStep` and `ReadFromMergeTree`.
    /// Under make_distributed_plan, only select the skip index; each worker adds the rest.
    const bool plan_will_be_shipped = settings.make_distributed_plan;

    QueryPlan::Node * node = parent_node;

    /// `topKThroughArrayJoin` moves the sort below `ARRAY JOIN` without a `LIMIT` step, after it checked the `LIMIT`
    auto * limit_step = typeid_cast<LimitStep *>(node->step.get());
    if (!limit_step && !typeid_cast<ArrayJoinStep *>(node->step.get()))
        return 0;
    if (node->children.size() != 1)
        return 0;

    /// Cannot support LIMIT 10 WITH TIES because we don't know how many rows will be output
    if (limit_step && limit_step->withTies())
        return 0;

    /// TopK filtering can skip source rows, so it is incompatible with exact rows_before_limit_at_least.
    if (limit_step && limit_step->alwaysReadTillEnd())
        return 0;

    node = node->children.front();

    /// `tryExecuteFunctionsAfterSorting` (the `liftUpFunctions` optimization, which runs
    /// earlier in the same pass) lifts expressions that don't depend on the sort columns
    /// above `Sort`, placing `ExpressionStep`s between `Limit` and `Sort`. This happens,
    /// for example, when selecting an `ALIAS` column with `ORDER BY ... LIMIT` (issue
    /// #96452): the `ALIAS` is computed from a physical column that is not part of the
    /// sort key, so its expression is lifted above the `Sort`. Walk through such
    /// expressions so the top-K optimization still recognizes the underlying `Sort`.
    /// The lifted expressions never touch the sort columns, so they do not affect either
    /// the sort-column resolution below or the threshold tracking on the read step.
    while (auto * above_expr = typeid_cast<ExpressionStep *>(node->step.get()))
    {
        if (node->children.size() != 1)
            return 0;
        /// `arrayJoin` changes the number of rows, so it is not enough to read just the
        /// top-K source rows: `LIMIT` must be applied to the rows produced by `arrayJoin`,
        /// not to the source rows. Enabling skip-index / dynamic top-K filtering here could
        /// discard source rows that are still needed to produce `LIMIT` rows after the
        /// expansion. Bail out, consistent with the same check in `optimizeLazyMaterialization2`.
        if (above_expr->getExpression().hasArrayJoin())
            return 0;
        /// The lifted expression is evaluated after the `Limit`, on the top-K rows only.
        /// If it contains a function whose result depends on the rows that flow through it,
        /// enabling top-K filtering would change its visible values, so bail out.
        if (!canObserveOnlyTopKRows(above_expr->getExpression()))
            return 0;
        node = node->children.front();
    }

    auto * sorting_step = typeid_cast<SortingStep *>(node->step.get());
    if (!sorting_step)
        return 0;
    if (node->children.size() != 1)
        return 0;

    node = node->children.front();
    auto * expression_step = typeid_cast<ExpressionStep *>(node->step.get());
    if (expression_step)
    {
        /// `arrayJoin` changes the number of rows. The dynamic top-K prewhere filter
        /// applies the threshold to source rows BEFORE the expansion, while the sort
        /// + limit operates on EXPANDED rows. Mixing the two breaks the assumption
        /// that "rows seen by the filter" equals "rows seen by the sort": the
        /// threshold can stabilize at the wrong value, letting the wrong source rows
        /// through and producing non-deterministic / incorrect results. See #82279.
        if (expression_step->getExpression().hasArrayJoin())
            return 0;
        if (node->children.size() != 1)
            return 0;
        node = node->children.front();
    }

    auto * filter_step = typeid_cast<FilterStep *>(node->step.get());
    if (filter_step)
    {
        /// Same reasoning as above: `arrayJoin` inside a `FilterStep` below the sort
        /// breaks the top-K source-row threshold assumption. See #82279.
        if (filter_step->getExpression().hasArrayJoin())
            return 0;
        if (node->children.size() != 1)
            return 0;
        node = node->children.front();
    }

    auto * read_from_mergetree_step = typeid_cast<ReadFromMergeTree *>(node->step.get());

    /// A plan can be optimized more than once (`StorageMerge` child plans, set subplans).
    if (read_from_mergetree_step && read_from_mergetree_step->isSelectedForTopKFilterOptimization())
        return 0;

    size_t n = limit_step ? limit_step->getLimitForSorting() : sorting_step->getLimit();
    if (!n || (settings.max_limit_for_top_k_optimization && n > settings.max_limit_for_top_k_optimization))
        return 0;

    SortingStep::Type sorting_step_type = sorting_step->getType();
    if (sorting_step_type != SortingStep::Type::Full)
        return 0;

    const auto & sort_description = sorting_step->getSortDescription();

    const size_t num_sort_columns = sort_description.size();
    auto sort_column_name = sort_description.front().column_name;

    const auto & sort_column = sorting_step->getInputHeaders().front()->getByName(sort_column_name);

    /// The sort column may be renamed between `Sort` and the reading step (e.g. the
    /// analyzer's "Change column names to column identifiers" stage turns `time` into
    /// `__table1.time`). Resolve the name through the DAG of each intermediate step,
    /// top to bottom. The renames are not necessarily all in one step: when selecting
    /// an `ALIAS` column with `WHERE ... ORDER BY ... LIMIT` (issue #96452),
    /// `liftUpFunctions` splits the expression below `Sort` and leaves the renaming
    /// `ExpressionStep` separate from the `FilterStep` below it, so resolving through
    /// only one of them loses the optimization.
    if (expression_step)
    {
        auto resolved = resolveColumnThroughDAG(expression_step->getExpression(), sort_column_name);
        if (!resolved)
        {
            LOG_DEBUG(getLogger("optimizeTopK"), "Could not resolve sort column {} through ExpressionStep", sort_column_name);
            return 0;
        }
        sort_column_name = std::move(*resolved);
    }

    if (filter_step)
    {
        auto resolved = resolveColumnThroughDAG(filter_step->getExpression(), sort_column_name);
        if (!resolved)
        {
            LOG_DEBUG(getLogger("optimizeTopK"), "Could not resolve sort column {} through FilterStep", sort_column_name);
            return 0;
        }
        sort_column_name = std::move(*resolved);
    }

    const auto & sort_col_desc = sort_description.front();

    const ColumnWithTypeAndName read_sort_column{sort_column.type, sort_column_name};

    /// The steps between the sort and the read. The filters of the read itself are checked with the read.
    const bool steps_depend_on_block = (filter_step && isSensitiveToTopKFilter(filter_step->getExpression()))
        || (expression_step && isSensitiveToTopKFilter(expression_step->getExpression()));

    if (!read_from_mergetree_step)
    {
        if (plan_will_be_shipped)
            return 0;
        /// Formats apply the row-level filter after the threshold filter.
        const auto * source_step = dynamic_cast<const SourceStepWithFilterBase *>(node->step.get());
        const auto prewhere_info = source_step ? source_step->getPrewhereInfo() : nullptr;
        const auto row_level_filter = source_step ? source_step->getRowLevelFilter() : nullptr;
        if (steps_depend_on_block || (prewhere_info && isSensitiveToTopKFilter(prewhere_info->prewhere_actions))
            || (row_level_filter && isSensitiveToTopKFilter(row_level_filter->actions)))
            return 0;
        return tryTopKForFormatSource(
            node->step.get(), sorting_step, sort_column, sort_column_name, sort_col_desc, num_sort_columns, n, settings);
    }

    const auto & read_columns = read_from_mergetree_step->getAllColumnNames();
    const bool returns_sort_column = std::find(read_columns.begin(), read_columns.end(), sort_column_name) != read_columns.end();
    if (!returns_sort_column)
        LOG_DEBUG(getLogger("optimizeTopK"), "Could not find column {} in ReadFromMergeTreeStep", sort_column_name);

    /// `optimizeReadInOrder` decides later; expect it when the sort column is the first of the sorting key.
    bool expects_read_in_sort_order = false;
    if (settings.read_in_order)
    {
        const auto & sorting_key = read_from_mergetree_step->getStorageMetadata()->getSortingKey();
        expects_read_in_sort_order = !sorting_key.column_names.empty() && sorting_key.column_names[0] == sort_column_name;
    }

    const TopKReadFacts facts{
        .is_final = read_from_mergetree_step->isQueryWithFinal(),
        .returns_sort_column = returns_sort_column,
        .has_minmax_index = read_from_mergetree_step->isSkipIndexAvailableForTopK(sort_column_name),
        .can_skip_granules_while_reading = settings.use_skip_indexes_on_data_read,
        .expects_read_in_sort_order = expects_read_in_sort_order,
        .prewhere_info = read_from_mergetree_step->getPrewhereInfo(),
        .row_level_filter = read_from_mergetree_step->getRowLevelFilter()};
    auto top_k = prepareTopKForMergeTreeRead(
        read_sort_column, sort_col_desc, num_sort_columns, n, filter_step != nullptr, steps_depend_on_block, plan_will_be_shipped, facts, settings);
    if (!top_k)
        return 0;

    /// `installTopKDynamicFilter` adds the `__topKFilter` to the PREWHERE later, after `optimizePrewhere`.
    if (top_k->info.threshold_tracker)
        sorting_step->setTopKThresholdTracker(top_k->info.threshold_tracker);
    read_from_mergetree_step->setTopKColumn(top_k->info);

    return 0;
}

/// The reader and the PREWHERE read steps find columns by name, so another node under the same name
/// would be taken for this one.
static bool hasResultNameClash(const ActionsDAG & dag, const ActionsDAG::Node * node)
{
    for (const auto & other : dag.getNodes())
        if (&other != node && other.result_name == node->result_name)
            return true;
    return false;
}

PrewhereInfoPtr buildTopKDynamicFilterPrewhere(const PrewhereInfoPtr & existing_prewhere_info, const TopKFilterInfo & top_k_filter_info)
{
    auto filter_function = DB::createInternalFunctionTopKFilterResolver(
        top_k_filter_info.threshold_tracker, top_k_filter_info.rows_equal_to_threshold_dropped);

    auto prewhere_info = std::make_shared<PrewhereInfo>();
    if (existing_prewhere_info)
    {
        /// A PREWHERE promoted after the read was stamped reaches this point unchecked.
        if (isSensitiveToTopKFilter(existing_prewhere_info->prewhere_actions))
            return nullptr;

        ActionsDAG combined = existing_prewhere_info->prewhere_actions.clone();
        const auto * existing_filter_node = &combined.findInOutputs(existing_prewhere_info->prewhere_column_name);

        /// Built in place: `ActionsDAG::mergeNodes` would replace new nodes with existing ones of the same name.
        const ActionsDAG::Node * sort_column_node = nullptr;
        for (const auto * input : combined.getInputs())
        {
            if (input->result_name == top_k_filter_info.column_name)
            {
                sort_column_node = input;
                break;
            }
        }

        if (sort_column_node)
        {
            /// The threshold tracker compares against values of `data_type`.
            if (!sort_column_node->result_type->equals(*top_k_filter_info.data_type))
                return nullptr;
        }
        else
        {
            /// A node under that name which is not one of the DAG's sources is not the read's column.
            for (const auto & dag_node : combined.getNodes())
                if (dag_node.result_name == top_k_filter_info.column_name)
                    return nullptr;
            sort_column_node = &combined.addInput(top_k_filter_info.column_name, top_k_filter_info.data_type);
        }

        const auto * filter_node = &combined.addFunction(filter_function, {sort_column_node}, {});
        if (hasResultNameClash(combined, filter_node))
            return nullptr;

        /// Flat, with the threshold filter first: the children of the root `and` become the PREWHERE read
        /// steps, in order, and the threshold filter reads only the sort column.
        ActionsDAG::NodeRawConstPtrs conditions;
        conditions.push_back(filter_node);
        const bool existing_is_conjunction = existing_filter_node->type == ActionsDAG::ActionType::FUNCTION
            && existing_filter_node->function_base && existing_filter_node->function_base->getName() == "and";
        if (existing_is_conjunction)
            conditions.insert(conditions.end(), existing_filter_node->children.begin(), existing_filter_node->children.end());
        else
            conditions.push_back(existing_filter_node);

        FunctionOverloadResolverPtr func_builder_and
            = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());
        const auto * and_node = &combined.addFunction(func_builder_and, std::move(conditions), {});

        if (hasResultNameClash(combined, and_node))
            return nullptr;

        auto & outputs = combined.getOutputs();
        /// The PREWHERE step returns only its outputs, and the sort needs its column.
        if (std::ranges::find(outputs, sort_column_node) == outputs.end())
            outputs.push_back(sort_column_node);

        if (existing_prewhere_info->remove_prewhere_column)
            std::erase(outputs, existing_filter_node);
        outputs.push_back(and_node);

        prewhere_info->prewhere_actions = std::move(combined);
        prewhere_info->prewhere_column_name = and_node->result_name;
    }
    else
    {
        NameAndTypePair sort_column_name_and_type(top_k_filter_info.column_name, top_k_filter_info.data_type);
        ActionsDAG filter_dag({sort_column_name_and_type});
        const auto * filter_node = &filter_dag.addFunction(filter_function, {filter_dag.getInputs().front()}, {});
        filter_dag.getOutputs().push_back(filter_node);
        prewhere_info->prewhere_column_name = filter_node->result_name;
        prewhere_info->prewhere_actions = std::move(filter_dag);
    }

    prewhere_info->remove_prewhere_column = true;
    prewhere_info->need_filter = !existing_prewhere_info || existing_prewhere_info->need_filter;
    return prewhere_info;
}

void installTopKDynamicFilter(QueryPlan::Node & node, QueryPlan::Nodes & nodes)
{
    if (node.children.size() != 1)
        return;

    auto * child_node = node.children.front();
    auto * read_from_mergetree_step = typeid_cast<ReadFromMergeTree *>(child_node->step.get());
    if (!read_from_mergetree_step || !read_from_mergetree_step->hasPendingTopKDynamicFilter())
        return;

    /// Reading in order makes the filter reject every later row, so the LIMIT cannot stop the read early.
    /// The stamp stays: it still salts the query condition cache key and selects the skip-index marks.
    if (read_from_mergetree_step->getInputOrder())
    {
        read_from_mergetree_step->clearPendingTopKDynamicFilter();
        return;
    }

    const auto & top_k_filter_info = *read_from_mergetree_step->getTopKFilterInfo();
    read_from_mergetree_step->clearPendingTopKDynamicFilter();

    /// A projection read inherits the stamp but reads a stored `_part_offset` as `_parent_part_offset`.
    const auto & read_columns = read_from_mergetree_step->getAllColumnNames();
    if (std::ranges::find(read_columns, top_k_filter_info.column_name) == read_columns.end())
        return;

    auto initial_header = read_from_mergetree_step->getOutputHeader();

    auto prewhere_info = buildTopKDynamicFilterPrewhereForRead(read_from_mergetree_step->getPrewhereInfo(), top_k_filter_info, *initial_header);
    if (!prewhere_info)
        return;

    read_from_mergetree_step->updatePrewhereInfo(prewhere_info);
    auto updated_header = read_from_mergetree_step->getOutputHeader();

    if (!blocksHaveEqualStructure(*initial_header, *updated_header))
    {
        auto dag = ActionsDAG::makeConvertingActions(
            updated_header->getColumnsWithTypeAndName(),
            initial_header->getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Name,
            read_from_mergetree_step->getContext());

        auto & converting_node = nodes.emplace_back();
        converting_node.step = std::make_unique<ExpressionStep>(updated_header, std::move(dag));
        converting_node.children.push_back(child_node);
        node.children.front() = &converting_node;
    }
}

}
