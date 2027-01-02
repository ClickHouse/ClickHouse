#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/hasNullable.h>
#include <Formats/FormatFilterInfo.h>
#include <Functions/FunctionTopKFilter.h>
#include <Interpreters/ActionsDAG.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Databases/enableAllExperimentalSettings.h>
#include <Interpreters/Context.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/BlocksMarshallingStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromObjectStorageStep.h>
#include <Processors/QueryPlan/ReadFromParallelReplicas.h>
#include <Processors/QueryPlan/ReadFromRemote.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/TopKThresholdTracker.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/VirtualColumnUtils.h>
#include <Common/SipHash.h>
#include <Common/logger_useful.h>

#include <optional>

namespace DB::QueryPlanOptimizations
{

/// Returns the AggregatingStep if it is eligible for the top-K heap optimization.
static AggregatingStep * validateAggregatingStep(QueryPlan::Node * node, bool final)
{
    auto * aggregating_step = typeid_cast<AggregatingStep *>(node->step.get());
    if (!aggregating_step)
        return nullptr;

    if (aggregating_step->isGroupingSets())
        return nullptr;

    if (aggregating_step->inOrder())
        return nullptr;

    /// A partial aggregation gets the heap only where its merged groups are known to be sorted and limited above:
    /// from the shard-side Planner hook (`applyTopKPushdownToPartialAggregation`) and `applyOrderedGroupByTopKToSplit` for
    /// a real `ORDER BY` prefix, and from `tryOptimizeGroupByTopKOverRemoteMerge` and `applyGroupByTopKOfInitiator`
    /// without `ORDER BY`. A deserialized shipped plan is re-optimized on the follower, and synthesizing a sort + limit
    /// over *partial* states there would truncate each follower's group set independently, with no initiator-side sort
    /// to discard the resulting incomplete groups.
    if (aggregating_step->isFinal() != final)
        return nullptr;

    const auto & description = aggregating_step->getDescription();

    if (description.top_k)
        return nullptr;

    if (description.only_merge)
        return nullptr;

    if (description.overflow_row)
        return nullptr;

    if (aggregating_step->getSettings().max_rows_to_group_by > 0)
        return nullptr;

    if (description.keys.empty())
        return nullptr;

    return aggregating_step;
}


/// The input column an output of the DAG is a plain copy of, through aliases only (the analyzer renames
/// `a` to `__table1.a` this way); nothing if the output is computed.
static std::optional<String> findPassedThroughInput(const ActionsDAG & dag, const String & output_name)
{
    const auto * node = dag.tryFindInOutputs(output_name);
    if (!node)
        return std::nullopt;

    while (node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.front();

    if (node->type != ActionsDAG::ActionType::INPUT)
        return std::nullopt;

    return node->result_name;
}

static NameSet inputsOfOutputs(const ActionsDAG & dag, const NameSet & names)
{
    NameSet inputs;
    VectorWithMemoryTracking<const ActionsDAG::Node *> stack;
    for (const auto & name : names)
    {
        if (const auto * output = dag.tryFindInOutputs(name))
            stack.push_back(output);
        else
            inputs.insert(name);
    }

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        if (!visited.insert(node).second)
            continue;
        if (node->type == ActionsDAG::ActionType::INPUT)
            inputs.insert(node->result_name);
        for (const auto * child : node->children)
            stack.push_back(child);
    }
    return inputs;
}

static bool outputsAreDeterministic(const ActionsDAG & dag, const NameSet & names)
{
    for (const auto & name : names)
        if (const auto * output = dag.tryFindInOutputs(name); output && !VirtualColumnUtils::isDeterministic(output))
            return false;
    return true;
}

static bool hasNonDeterministicOutput(const ActionsDAG & dag)
{
    return std::ranges::any_of(
        dag.getOutputs(), [](const ActionsDAG::Node * output) { return !VirtualColumnUtils::isDeterministic(output); });
}

/// The defaults the reader evaluates, with its context, for the read columns it fills from them in some part. Throws if one does not resolve.
static std::optional<ActionsDAG> buildMissingDefaults(const ReadFromMergeTree & read)
{
    const auto & columns = read.getStorageMetadata()->getColumns();
    auto missing_in_some_part = [&](const String & name)
    {
        return columns.getDefault(name) && read.fillsColumnFromDefaultInSomePart(name);
    };

    NameSet read_columns;
    NamesAndTypesList missing_read_columns;
    for (const auto & name : read.getAllColumnNames())
    {
        auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name);
        if (!column)
            continue;
        String name_in_storage = column->getNameInStorage();
        if (read_columns.insert(name_in_storage).second && missing_in_some_part(name_in_storage))
            missing_read_columns.push_back(columns.getPhysical(name_in_storage));
    }

    if (missing_read_columns.empty())
        return {};

    Block present_in_all_parts;
    for (const auto & column : columns.getAllPhysical())
        if (!missing_in_some_part(column.name))
            present_in_all_parts.insert(ColumnWithTypeAndName(column.type, column.name));

    auto context = Context::createCopy(read.getMergeTreeData().getContext());
    enableAllExperimentalSettings(context);
    return evaluateMissingDefaults(present_in_all_parts, missing_read_columns, columns, context);
}

static UInt64 groupByTopKPlanHash(
    const String & key_name,
    const DataTypePtr & key_type,
    size_t num_key_columns,
    size_t limit,
    const AggregatingStep & aggregating_step,
    const VectorWithMemoryTracking<const ActionsDAG *> & path_expressions,
    const ActionsDAG * missing_defaults,
    const VectorWithMemoryTracking<int> & directions,
    const VectorWithMemoryTracking<int> & nulls_directions)
{
    SipHash hash;
    hash.update(std::string_view("group_by_top_k"));
    hash.update(key_name);
    const String type_name = key_type->getName();
    hash.update(type_name);
    hash.update(num_key_columns);
    hash.update(limit);

    const Names aggregation_keys = aggregating_step.getKeyNames();
    const auto & aggregation_input_header = *aggregating_step.getInputHeaders().front();
    hash.update(aggregation_keys.size());
    for (const auto & aggregation_key : aggregation_keys)
    {
        hash.update(aggregation_key);
        hash.update(aggregation_input_header.getByName(aggregation_key).type->getName());
    }

    hash.update(path_expressions.size());
    for (const auto * expression : path_expressions)
        expression->updateHash(hash);
    if (missing_defaults)
        missing_defaults->updateHash(hash);

    hash.update(directions.size());
    for (size_t i = 0; i < directions.size(); ++i)
    {
        hash.update(directions[i]);
        hash.update(nulls_directions[i]);
    }
    return hash.get64();
}

/// Links the top-K heap of the aggregation to a reading step of a format (Parquet) below it, through
/// `FormatTopKFilterInfo` the way `tryOptimizeTopK` does for `ORDER BY column LIMIT n`: the reader drops
/// the rows beyond the boundary and skips whole row groups by their statistics. The reader only ever acts
/// on "every row beyond the boundary", which holds for a group as well as for a row, so the same filter
/// serves the heap of the aggregation. Its query condition cache entries are keyed by `plan_hash`, which
/// covers all grouping keys, so they are never shared with an `ORDER BY` read.
static TopKThresholdTrackerPtr tryAttachFormatDynamicFilter(
    IQueryPlanStep & step,
    const String & key_name,
    int direction,
    int nulls_direction,
    UInt64 plan_hash,
    const NameSet & columns_deciding_threshold,
    bool has_non_deterministic_expression,
    const Optimization::ExtraSettings & settings,
    const LoggerPtr & log)
{
    auto * source_step = dynamic_cast<SourceStepWithFilterBase *>(&step);
    if (!source_step)
        return nullptr;

    /// Formats apply the row-level filter after the threshold filter.
    const auto & prewhere_info = source_step->getPrewhereInfo();
    const auto & row_level_filter = source_step->getRowLevelFilter();
    if ((prewhere_info && dependsOnItsBlock(prewhere_info->prewhere_actions))
        || (row_level_filter && dependsOnItsBlock(row_level_filter->actions)))
    {
        LOG_TRACE(log, "No dynamic filter: the filter of the reading step depends on its block");
        return nullptr;
    }

    const auto * key_column = source_step->getOutputHeader()->findByName(key_name);
    if (!key_column)
    {
        LOG_TRACE(log, "No dynamic filter: the key {} is not read from the source", key_name);
        return nullptr;
    }

    const auto * key_tuple_type = typeid_cast<const DataTypeTuple *>(key_column->type.get());
    if (hasRuntimeTypedType(key_column->type) || (key_tuple_type && key_tuple_type->getElements().empty())
        || (!key_column->type->haveMaximumSizeOfValue() && !settings.use_top_k_dynamic_filtering_for_variable_length_types))
    {
        LOG_TRACE(log, "No dynamic filter: the key {} has type {}", key_name, key_column->type->getName());
        return nullptr;
    }

    if (!source_step->supportsTopKDynamicFilter(*key_column))
    {
        LOG_TRACE(log, "No dynamic filter: the source does not filter by the key {} itself", key_name);
        return nullptr;
    }

    if (has_non_deterministic_expression)
    {
        auto * read_from_object_storage = typeid_cast<ReadFromObjectStorageStep *>(source_step);
        if (!read_from_object_storage)
        {
            LOG_TRACE(log, "No dynamic filter: an expression between the read and the aggregation is not deterministic");
            return nullptr;
        }
        read_from_object_storage->disableTopKQueryConditionCache();
    }

    SortColumnDescription key_sort_description(key_name, direction, nulls_direction);
    auto threshold_tracker = createTopKThresholdTracker(key_sort_description, *key_column->type);

    auto info = std::make_shared<FormatTopKFilterInfo>();
    info->column_name = key_name;
    info->threshold_tracker = threshold_tracker;
    info->plan_hash = plan_hash;
    info->filter_rows = true;
    info->columns_deciding_threshold.assign(columns_deciding_threshold.begin(), columns_deciding_threshold.end());
    source_step->setTopKFilter(std::move(info));

    LOG_TRACE(log, "Filtering rows and skipping row groups of {} by the top-K boundary of the aggregation", key_name);
    return threshold_tracker;
}

/// Links the top-K heap of the aggregation to the reading step below it.
///
/// The heap admits only keys not worse than its boundary once it holds `LIMIT` of them, so a row whose
/// first ranked key column is beyond the boundary can never reach the result. When that column is a
/// table column that travels to the aggregation untouched, the reading step can act on the boundary
/// too, as `ORDER BY column LIMIT n` does with `__topKFilter` (see `tryOptimizeTopK`): a PREWHERE with
/// the running boundary drops such rows before the other columns are read, and the boundary skips
/// whole granules through the primary key or a `minmax` skip index on the column. Returns the tracker
/// the heap must publish into, or null when the plan shape does not allow it.
///
/// Runs at the end of plan optimization, after PREWHERE was moved and index analysis ran, so unlike
/// `tryOptimizeTopK` it conjoins its filter with the existing PREWHERE and re-salts the query condition
/// cache key of the WHERE filter, which `updateQueryConditionCache` set before the read became a top-K read.
static TopKThresholdTrackerPtr tryAttachDynamicFilter(
    QueryPlan::Node * aggregating_node,
    const AggregatingStep & aggregating_step,
    size_t limit,
    size_t num_key_columns,
    const VectorWithMemoryTracking<int> & directions,
    const VectorWithMemoryTracking<int> & nulls_directions,
    const Optimization::ExtraSettings & settings,
    QueryPlan::Nodes & nodes)
{
    if (!settings.enable_group_by_top_k_dynamic_filtering)
        return nullptr;

    const int direction = directions.front();
    const int nulls_direction = nulls_directions.front();

    if (aggregating_node->children.size() != 1)
        return nullptr;

    /// The name of the key column at the current step; it changes on the way down, as the steps
    /// may alias the column (`__table1.a` at the aggregation is `a` at the read).
    String key_name = aggregating_step.getKeyNames().front();
    auto log = getLogger("optimizeGroupByTopK");

    /// Descend through the steps that pass the key column through without computing anything
    /// over it, down to the reading step.
    QueryPlan::Node * node = aggregating_node->children.front();
    FilterStep * closest_filter_step = nullptr;
    ReadFromMergeTree * read_step = nullptr;
    /// An expression deterministic only within one query (`__applyFilter`, `now`, `joinGet`, also as a column default or a virtual column
    /// like `_disk_name`) changes the boundary, as a filter or a grouping key, through data the query condition cache key does not include.
    bool has_non_deterministic_expression = false;
    /// The expressions between the read and the aggregation, for the query condition cache salt below.
    VectorWithMemoryTracking<const ActionsDAG *> path_expressions;
    const Names aggregation_keys = aggregating_step.getKeyNames();
    NameSet columns_deciding_threshold(aggregation_keys.begin(), aggregation_keys.end());

    while (!read_step)
    {
        if (auto * expression_step = typeid_cast<ExpressionStep *>(node->step.get()))
        {
            /// The filter shrinks the blocks this step sees, so an expression that depends on its block
            /// (`rowNumberInBlock`, `runningDifference`, `rand`) could change the result.
            if (dependsOnItsBlock(expression_step->getExpression()))
            {
                LOG_TRACE(log, "No dynamic filter: the expression step depends on its block");
                return nullptr;
            }

            auto input_name = findPassedThroughInput(expression_step->getExpression(), key_name);
            if (!input_name)
            {
                LOG_TRACE(log, "No dynamic filter: the expression step does not pass the key {} through", key_name);
                return nullptr;
            }
            key_name = std::move(*input_name);
            path_expressions.push_back(&expression_step->getExpression());
            if (!outputsAreDeterministic(expression_step->getExpression(), columns_deciding_threshold))
                has_non_deterministic_expression = true;
            columns_deciding_threshold = inputsOfOutputs(expression_step->getExpression(), columns_deciding_threshold);
        }
        else if (auto * filter_step = typeid_cast<FilterStep *>(node->step.get()))
        {
            /// The filter shrinks the blocks this step sees, so an expression that depends on its block
            /// (`rowNumberInBlock`, `runningDifference`, `rand`) could change the result.
            if (dependsOnItsBlock(filter_step->getExpression()))
            {
                LOG_TRACE(log, "No dynamic filter: the filter step depends on its block");
                return nullptr;
            }

            auto input_name = findPassedThroughInput(filter_step->getExpression(), key_name);
            if (!input_name)
            {
                LOG_TRACE(log, "No dynamic filter: the filter step does not pass the key {} through", key_name);
                return nullptr;
            }
            key_name = std::move(*input_name);
            closest_filter_step = filter_step;
            path_expressions.push_back(&filter_step->getExpression());
            if (!outputsAreDeterministic(filter_step->getExpression(), columns_deciding_threshold))
                has_non_deterministic_expression = true;
            columns_deciding_threshold.insert(filter_step->getFilterColumnName());
            columns_deciding_threshold = inputsOfOutputs(filter_step->getExpression(), columns_deciding_threshold);

            const auto * filter_node = filter_step->getExpression().tryFindInOutputs(filter_step->getFilterColumnName());
            if (!filter_node || !VirtualColumnUtils::isDeterministicAllowingTopKFilter(filter_node))
                has_non_deterministic_expression = true;
        }
        else if (auto * read = typeid_cast<ReadFromMergeTree *>(node->step.get()))
        {
            read_step = read;
            break;
        }
        else if (dynamic_cast<SourceStepWithFilterBase *>(node->step.get()))
        {
            UInt64 plan_hash = groupByTopKPlanHash(
                key_name,
                aggregating_step.getInputHeaders().front()->getByName(aggregation_keys.front()).type,
                num_key_columns, limit, aggregating_step, path_expressions, /*missing_defaults=*/ nullptr, directions, nulls_directions);
            return tryAttachFormatDynamicFilter(
                *node->step, key_name, direction, nulls_direction, plan_hash, columns_deciding_threshold,
                has_non_deterministic_expression, settings, log);
        }
        else
        {
            LOG_TRACE(log, "No dynamic filter: step {} between the aggregation and the reading step", node->step->getName());
            return nullptr;
        }

        if (node->children.size() != 1)
            return nullptr;
        node = node->children.front();
    }

    /// FINAL deduplicates rows by the sorting key while reading; dropping a row before that can change which
    /// version of another row survives.
    ///
    /// A read from parallel replicas is fine: the heap it feeds is the partial aggregation of this replica, which ranks
    /// only the rows this replica reads. Its boundary is never tighter than the one over all rows, so a row beyond it
    /// cannot be in any group the query returns.
    if (read_step->isQueryWithFinal())
    {
        LOG_TRACE(log, "No dynamic filter: the read is FINAL");
        return nullptr;
    }

    const auto & read_columns = read_step->getAllColumnNames();
    const auto & header = *read_step->getOutputHeader();

    /// A physical column of the table, not a virtual one: `__topKFilter` runs as a PREWHERE over the stored column.
    if (std::find(read_columns.begin(), read_columns.end(), key_name) == read_columns.end() || !header.has(key_name)
        || !read_step->getStorageMetadata()->getColumns().hasPhysical(key_name))
    {
        LOG_TRACE(log, "No dynamic filter: the key {} is not a physical column read from the table", key_name);
        return nullptr;
    }

    const auto & key_column = header.getByName(key_name);

    /// The same type restrictions as `tryOptimizeTopK`: no Dynamic, Variant or JSON anywhere in the key, no empty
    /// tuples, and comparing variable-length values row by row may cost more than it saves.
    const auto * key_tuple_type = typeid_cast<const DataTypeTuple *>(key_column.type.get());
    if (hasRuntimeTypedType(key_column.type) || (key_tuple_type && key_tuple_type->getElements().empty())
        || (!key_column.type->haveMaximumSizeOfValue() && !settings.use_top_k_dynamic_filtering_for_variable_length_types))
    {
        LOG_TRACE(log, "No dynamic filter: the key {} has type {}", key_name, key_column.type->getName());
        return nullptr;
    }

    std::optional<ActionsDAG> missing_defaults;
    try
    {
        missing_defaults = buildMissingDefaults(*read_step);
    }
    catch (const Exception &)
    {
        LOG_TRACE(log, "No dynamic filter: a column default of the read does not resolve");
        return nullptr;
    }

    /// The reader evaluates the defaults on the block the filter shrank, like the steps above.
    if (missing_defaults && dependsOnItsBlock(*missing_defaults))
    {
        LOG_TRACE(log, "No dynamic filter: a column default of the read depends on its block");
        return nullptr;
    }

    if (missing_defaults && hasNonDeterministicOutput(*missing_defaults))
        has_non_deterministic_expression = true;

    const auto & virtuals = read_step->getStorageMetadata()->virtuals;
    for (const auto & name : read_columns)
    {
        const auto * virtual_column
            = virtuals.tryGetDescription(name, VirtualsKind::All, VirtualsMaterializationPlace::All);
        if (virtual_column && !virtual_column->deterministic)
            has_non_deterministic_expression = true;
    }

    SortColumnDescription key_sort_description(key_name, direction, nulls_direction);
    auto threshold_tracker = createTopKThresholdTracker(key_sort_description, *key_column.type);

    /// `where_clause = true` keeps `MergeTreeDataSelectExecutor` from narrowing the read up front to the granules
    /// that hold the `LIMIT` smallest rows (`getTopKMarks`): a group needs all of its rows, and `LIMIT` rows may
    /// hold fewer than `LIMIT` distinct keys. Only the boundary-driven filtering and granule skipping apply here.
    TopKFilterInfo info{key_name, key_column.type, num_key_columns, limit, direction, /*where_clause=*/ true, threshold_tracker, /*condition_hash=*/ 0};

    /// Built the way `installTopKDynamicFilter` builds it: the existing PREWHERE must not depend on its block, and
    /// `__topKFilter` must bind to the column the read produces, not to a computed node of the PREWHERE under its name.
    auto initial_header = read_step->getOutputHeader();
    auto new_prewhere_info = buildTopKDynamicFilterPrewhere(read_step->getPrewhereInfo(), info);
    if (!new_prewhere_info || initial_header->has(new_prewhere_info->prewhere_column_name))
    {
        LOG_TRACE(log, "No dynamic filter: the filter over {} cannot be combined with the PREWHERE of the read", key_name);
        return nullptr;
    }

    read_step->updatePrewhereInfo(new_prewhere_info);
    auto updated_header = read_step->getOutputHeader();

    if (!blocksHaveEqualStructure(*initial_header, *updated_header))
    {
        auto dag = ActionsDAG::makeConvertingActions(
            updated_header->getColumnsWithTypeAndName(),
            initial_header->getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Name,
            read_step->getContext());

        auto converting_step = std::make_unique<ExpressionStep>(updated_header, std::move(dag));
        auto & converting_node = nodes.emplace_back();
        converting_node.step = std::move(converting_step);

        /// The reading node takes the converting step and moves its own step into the new child node,
        /// so the parent does not have to be touched.
        node->children.push_back(&converting_node);
        std::swap(node->step, converting_node.step);
    }

    /// Salts the query condition cache key the way `tryOptimizeTopK` does, with an extra mark so that a
    /// `GROUP BY key LIMIT n` read never shares entries with an `ORDER BY key LIMIT n` read over the same table.
    /// Unlike `ORDER BY`, the boundary on the first key column depends on every grouping key: the heap ranks
    /// groups, and the number of groups per value of the first key depends on the other keys (`GROUP BY a, b`
    /// and `GROUP BY a, c` reach different boundaries on `a` over the same rows). So the salt includes all the
    /// grouping keys with their types and the order of every ranked key, not only the first one. Only the first
    /// key has to be passed through unchanged, the others may be computed between the read and the aggregation
    /// (`GROUP BY a, g` over `SELECT a, b % 100 AS g`), and the name of a computed key does not always identify its
    /// expression (a column of a subquery), so the salt also includes every expression between the read and the aggregation.
    info.condition_hash = groupByTopKPlanHash(
        info.column_name, info.data_type, info.num_sort_columns, info.limit_n, aggregating_step, path_expressions,
        missing_defaults ? &*missing_defaults : nullptr, directions, nulls_directions);

    read_step->setTopKColumn(info);

    /// This pass runs after `disableTopKQueryConditionCacheUnderNonDeterministicFilters`, so it applies the same
    /// protection itself: under such an expression the boundary-dependent PREWHERE entries must be neither reused nor written.
    if (has_non_deterministic_expression)
        read_step->disableTopKPrewhereQueryConditionCache();

    /// `updateQueryConditionCache` tagged the WHERE filter with the hash of the plain predicate. Under the running
    /// filter the granules it sees are only those the boundary let through, so the entry must be salted with the
    /// top-K parameters (the same way `updateQueryConditionCache` salts a read stamped by `tryOptimizeTopK`), or
    /// dropped when the cache is not to be used for top-K reads at all or an expression above the read is not deterministic.
    if (closest_filter_step && closest_filter_step->hasConditionForQueryConditionCache())
    {
        if (settings.use_query_condition_cache_for_top_k && !has_non_deterministic_expression)
            closest_filter_step->saltConditionForQueryConditionCache(read_step->getTopKFilterInfo()->condition_hash);
        else
            closest_filter_step->resetConditionForQueryConditionCache();
    }

    LOG_TRACE(log, "Filtering and skipping granules of {} by the top-K boundary of the aggregation", key_name);
    return threshold_tracker;
}

static void applyTopK(
    QueryPlan::Node * aggregating_node,
    AggregatingStep & aggregating_step,
    Aggregator::Params::TopKParams top_k_params,
    const Optimization::ExtraSettings & settings,
    QueryPlan::Nodes & nodes)
{
    top_k_params.threshold_tracker = tryAttachDynamicFilter(
        aggregating_node,
        aggregating_step,
        top_k_params.k,
        top_k_params.key_columns,
        top_k_params.directions,
        top_k_params.nulls_directions,
        settings,
        nodes);

    aggregating_step.applyTopKOptimization(std::move(top_k_params));
}

/// The heap over all grouping keys ascending, the order of the sort synthesized for `GROUP BY ... LIMIT` without
/// `ORDER BY`. That sort only pays off while the heap bounds the hash table, so the heap never freezes.
static Aggregator::Params::TopKParams topKByAllKeys(size_t num_key_columns, size_t limit, const Optimization::ExtraSettings & settings)
{
    return Aggregator::Params::TopKParams{
        .k = limit,
        .directions = VectorWithMemoryTracking<int>(num_key_columns, 1),
        .nulls_directions = VectorWithMemoryTracking<int>(num_key_columns, 1),
        .key_columns = num_key_columns,
        .observation_rows = 0,
        .shared_boundary = settings.top_k_optimization_shared_boundary,
        .threshold_tracker = nullptr,
    };
}

/// Skips the steps that only rename columns. Query-based parallel replicas analyze the query they send to the replicas
/// on its own, and when it is a subquery its columns get other table aliases than the ones of the outer query, so the
/// planner renames them above the read. `liftUpUnion` then pushes the rename below the `Union`, into each branch.
static QueryPlan::Node * skipRenames(QueryPlan::Node * node)
{
    while (node->children.size() == 1)
    {
        const auto * expression_step = typeid_cast<const ExpressionStep *>(node->step.get());
        if (!expression_step)
            break;

        const auto & dag = expression_step->getExpression();
        if (!dag.trivial())
            break;

        for (const auto * output : dag.getOutputs())
        {
            while (output->type == ActionsDAG::ActionType::ALIAS)
                output = output->children.front();
            if (output->type != ActionsDAG::ActionType::INPUT)
                return node;
        }

        node = node->children.front();
    }
    return node;
}

/// `GROUP BY ... LIMIT n` without `ORDER BY` that merges the partial states of parallel replicas:
///
///   Limit - [Expression] - MergingAggregated - Union - Aggregating (the local replica, partial)
///                                                    - ReadFromRemoteParallelReplicas / ReadFromParallelReplicas
///
/// or without the `Union` when nothing is read locally, and with the renames of the columns in between (`skipRenames`):
/// a rename keeps the values of the keys, so the heap of each replica and the sort above the merge order the groups the
/// same way. Any `n` groups answer the query, so it may return the smallest `n` by the keys, which a sort above the merge
/// selects. Then each replica may keep only its smallest `n` groups: a
/// group beyond them on one of them is beyond the smallest `n` overall. The local aggregation gets the heap here, the
/// remote ones through `distributed_group_by_top_k`.
///
/// Not over the shards of a `Distributed` table: they group by the types of their own tables, which the initiator
/// converts to its own only after the merge, and cannot always see.
static void tryOptimizeGroupByTopKOverRemoteMerge(
    QueryPlan::Node * node_above_merging,
    QueryPlan::Node * merging_node,
    size_t limit,
    const Optimization::ExtraSettings & settings,
    QueryPlan::Nodes & nodes)
{
    const auto & merging_step = typeid_cast<const MergingAggregatedStep &>(*merging_node->step);
    const auto & description = merging_step.getDescription();
    /// Under `max_rows_to_group_by` no replica would take the heap, and the sort would only cost.
    if (!merging_step.isFinal() || merging_step.isGroupingSets() || description.overflow_row || settings.max_rows_to_group_by > 0
        || description.keys.empty() || merging_node->children.size() != 1)
        return;

    /// The merge streams in the order of the keys and lets `LIMIT` stop it early, and the replicas aggregate in order,
    /// which takes no heap.
    if (merging_step.memoryBoundMergingWillBeUsed())
        return;

    QueryPlan::Node * input_node = skipRenames(merging_node->children.front());
    VectorWithMemoryTracking<QueryPlan::Node *> sources;
    if (typeid_cast<const UnionStep *>(input_node->step.get()))
    {
        for (auto * child : input_node->children)
            sources.push_back(skipRenames(child));
    }
    else
    {
        sources = {input_node};
    }

    VectorWithMemoryTracking<ReadFromParallelRemoteReplicasStep *> parallel_replicas_reads;
    VectorWithMemoryTracking<ReadFromParallelReplicasStep *> plan_fragment_reads;
    VectorWithMemoryTracking<QueryPlan::Node *> local_aggregating_nodes;
    /// Any other source keeps all its groups, which the sort handles as well.
    for (auto * source : sources)
    {
        if (typeid_cast<const ReadFromRemote *>(source->step.get()))
            return;
        if (auto * parallel_replicas_read = typeid_cast<ReadFromParallelRemoteReplicasStep *>(source->step.get()))
            parallel_replicas_reads.push_back(parallel_replicas_read);
        else if (auto * plan_fragment_read = typeid_cast<ReadFromParallelReplicasStep *>(source->step.get()))
            plan_fragment_reads.push_back(plan_fragment_read);
        else if (validateAggregatingStep(source, /*final=*/ false))
            local_aggregating_nodes.push_back(source);
        else if (const auto * aggregating_step = typeid_cast<const AggregatingStep *>(source->step.get()); aggregating_step && aggregating_step->inOrder())
            /// The other replicas read the same table, so they aggregate in order as well, without the heap.
            return;
    }

    if (parallel_replicas_reads.empty() && plan_fragment_reads.empty())
        return;

    SortDescription sort_description;
    sort_description.reserve(description.keys.size());
    for (const auto & key : description.getKeyNames())
        sort_description.emplace_back(key, /*direction=*/ 1, /*nulls_direction=*/ 1);

    auto synthesized_sort = std::make_unique<SortingStep>(
        merging_node->step->getOutputHeader(),
        std::move(sort_description),
        limit,
        SortingStep::Settings(settings.max_block_size));
    synthesized_sort->setStepDescription("Sorting for GROUP BY top-K", settings.max_step_description_length);

    auto & sort_node = nodes.emplace_back();
    sort_node.step = std::move(synthesized_sort);
    sort_node.children = {merging_node};
    chassert(node_above_merging->children.front() == merging_node);
    node_above_merging->children.front() = &sort_node;

    for (auto * parallel_replicas_read : parallel_replicas_reads)
        parallel_replicas_read->enableGroupByTopK(limit);
    for (auto * plan_fragment_read : plan_fragment_reads)
        plan_fragment_read->enableGroupByTopK(limit);

    for (auto * aggregating_node : local_aggregating_nodes)
    {
        auto & aggregating_step = typeid_cast<AggregatingStep &>(*aggregating_node->step);
        auto top_k_params = topKByAllKeys(aggregating_step.getDescription().keys.size(), limit, settings);
        applyTopK(aggregating_node, aggregating_step, std::move(top_k_params), settings, nodes);
    }
}

namespace
{

/// The aggregation that plan-based parallel replicas split, and its partial half that gets the heap instead.
struct SplitAggregation
{
    QueryPlan::Node * aggregating_node;
    AggregatingStep & partial_aggregating_step;
};

}

static size_t tryOptimizeGroupByTopKImpl(
    QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings, const SplitAggregation * split)
{
    if (!settings.enable_group_by_top_k_optimization)
        return 0;

    /// The distributed planner splits aggregation itself; shard-local heaps for that
    /// path are future work. `serialize_query_plan` is fine: `AggregatingStep::serialize`
    /// carries `top_k` since `Aggregating` step version 1, and omits it towards older
    /// followers (which then aggregate without the heap - the safe direction).
    if (settings.make_distributed_plan)
        return 0;

    /// The planner puts the heap on the partial aggregation of a distributed query itself
    /// (`applyTopKPushdownToPartialAggregation`); such a plan has no `LimitStep` above the aggregation,
    /// so only the link to the reading step is added here.
    if (auto * aggregating_step = typeid_cast<AggregatingStep *>(parent_node->step.get()))
    {
        const auto & top_k = aggregating_step->getDescription().top_k;
        if (top_k && !aggregating_step->getHints().top_k_threshold_tracker)
        {
            auto threshold_tracker = tryAttachDynamicFilter(
                parent_node,
                *aggregating_step,
                top_k->k,
                top_k->key_columns,
                top_k->directions,
                top_k->nulls_directions,
                settings,
                nodes);
            if (threshold_tracker)
                aggregating_step->setTopKThresholdTracker(std::move(threshold_tracker));
        }
        return 0;
    }

    auto * limit_step = typeid_cast<LimitStep *>(parent_node->step.get());
    if (!limit_step)
        return 0;

    if (limit_step->withTies())
        return 0;

    if (limit_step->alwaysReadTillEnd())
        return 0;

    size_t limit = limit_step->getLimitForSorting();
    if (limit < 1)
        return 0;

    if (settings.max_limit_for_top_k_optimization != 0 && limit > settings.max_limit_for_top_k_optimization)
        return 0;

    if (limit > Aggregator::Params::TopKParams::max_k)
    {
        LOG_DEBUG(
            getLogger("optimizeGroupByTopK"),
            "Skipping GROUP BY top-K optimization: the requested heap size {} is larger than the maximum {}",
            limit, Aggregator::Params::TopKParams::max_k);
        return 0;
    }

    if (parent_node->children.size() != 1)
        return 0;

    auto * next_node = parent_node->children.front();

    auto * sorting_step = typeid_cast<SortingStep *>(next_node->step.get());
    if (sorting_step)
    {
        if (sorting_step->getType() != SortingStep::Type::Full)
            return 0;
        if (next_node->children.size() != 1)
            return 0;
        next_node = next_node->children.front();
    }

    QueryPlan::Node * node_above_aggregation = parent_node;
    const ExpressionStep * expression_step = typeid_cast<const ExpressionStep *>(next_node->step.get());
    if (expression_step)
    {
        if (next_node->children.size() != 1)
            return 0;

        /// An arrayJoin between the aggregation and the limit changes row
        /// multiplicity: it can produce zero rows for a group, so the smallest
        /// N groups no longer guarantee N output rows and pruning loses groups
        /// the limit still needs.
        if (expression_step->getExpression().hasArrayJoin())
            return 0;

        node_above_aggregation = next_node;
        next_node = next_node->children.front();
    }

    /// A split aggregation keeps all its groups without a real `ORDER BY`: the merge has no sort above it to select them.
    if (split && (next_node != split->aggregating_node || !sorting_step))
        return 0;

    if (typeid_cast<const MergingAggregatedStep *>(next_node->step.get()))
    {
        if (!sorting_step)
            tryOptimizeGroupByTopKOverRemoteMerge(node_above_aggregation, next_node, limit, settings, nodes);
        return 0;
    }

    auto * aggregating_step = validateAggregatingStep(next_node, /*final=*/ true);
    if (!aggregating_step)
        return 0;

    QueryPlan::Node * aggregating_node = next_node;
    const Names keys = aggregating_step->getKeyNames();
    const auto & stats_collecting_params = aggregating_step->getSettings().stats_collecting_params;

    if (!settings.is_explain && stats_collecting_params.isCollectionAndUseEnabled())
    {
        const auto hint = getHashTablesStatistics<AggregationEntry>().getSizeHint(stats_collecting_params);
        if (hint && static_cast<Float64>(hint->sum_of_sizes) <= static_cast<Float64>(limit) * 1.5)
            return 0;
    }

    VectorWithMemoryTracking<int> directions;
    VectorWithMemoryTracking<int> nulls_directions;
    size_t num_key_columns = 0;

    if (sorting_step)
    {
        const auto & sort_description = sorting_step->getSortDescription();
        if (sort_description.empty())
            return 0;

        num_key_columns = std::min(sort_description.size(), keys.size());

        directions.reserve(num_key_columns);
        nulls_directions.reserve(num_key_columns);

        for (size_t i = 0; i < num_key_columns; ++i)
        {
            if (sort_description[i].column_name != keys[i])
                return 0;

            if (expression_step && !isSortKeyPassThrough(expression_step->getExpression(), keys[i]))
                return 0;

            if (sort_description[i].collator)
                return 0;

            directions.push_back(sort_description[i].direction);
            nulls_directions.push_back(sort_description[i].nulls_direction);
        }
    }
    else
    {
        num_key_columns = keys.size();
        directions.assign(num_key_columns, 1);
        nulls_directions.assign(num_key_columns, 1);

        SortDescription sort_description;
        sort_description.reserve(num_key_columns);

        for (const auto & key : keys)
            sort_description.emplace_back(key, /*direction=*/ 1, /*nulls_direction=*/ 1);

        auto synthesized_sort = std::make_unique<SortingStep>(
            aggregating_node->step->getOutputHeader(),
            std::move(sort_description),
            limit,
            SortingStep::Settings(settings.max_block_size));
        synthesized_sort->setStepDescription("Sorting for GROUP BY top-K", settings.max_step_description_length);

        auto & sort_node = nodes.emplace_back();

        sort_node.step = std::move(synthesized_sort);
        sort_node.children = {aggregating_node};
        chassert(node_above_aggregation->children.front() == aggregating_node);

        node_above_aggregation->children.front() = &sort_node;

        chassert(blocksHaveEqualStructure(
            *sort_node.step->getOutputHeader(), *aggregating_node->step->getOutputHeader()));
    }

    const bool synthetic_sort = sorting_step == nullptr;

    Aggregator::Params::TopKParams top_k_params{
        .k = limit,
        .directions = std::move(directions),
        .nulls_directions = std::move(nulls_directions),
        .key_columns = num_key_columns,
        .observation_rows = synthetic_sort ? 0 : settings.top_k_optimization_observation_rows,
        .shared_boundary = settings.top_k_optimization_shared_boundary,
        .threshold_tracker = nullptr,
    };

    if (split)
    {
        split->partial_aggregating_step.applyTopKOptimization(std::move(top_k_params));
        return 0;
    }

    top_k_params.threshold_tracker = tryAttachDynamicFilter(
        aggregating_node,
        *aggregating_step,
        limit,
        num_key_columns,
        top_k_params.directions,
        top_k_params.nulls_directions,
        settings,
        nodes);

    aggregating_step->applyTopKOptimization(std::move(top_k_params));

    return 0;
}

size_t tryOptimizeGroupByTopK(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings)
{
    return tryOptimizeGroupByTopKImpl(parent_node, nodes, settings, /*split=*/ nullptr);
}

void applyOrderedGroupByTopKToSplit(
    QueryPlan::Node * limit_node,
    QueryPlan::Node * aggregating_node,
    AggregatingStep & partial_aggregating_step,
    QueryPlan::Nodes & nodes,
    const Optimization::ExtraSettings & settings)
{
    SplitAggregation split{aggregating_node, partial_aggregating_step};
    tryOptimizeGroupByTopKImpl(limit_node, nodes, settings, &split);
}

void applyGroupByTopKOfInitiator(
    QueryPlan::Node & root, QueryPlan::Nodes & nodes, size_t limit, const Optimization::ExtraSettings & settings)
{
    if (settings.make_distributed_plan)
        return;

    /// A replica runs the query up to the partial aggregation, so it is the root, maybe below the sets it builds
    /// and the marshalling of its output.
    QueryPlan::Node * node = &root;
    while ((typeid_cast<const CreatingSetsStep *>(node->step.get()) || typeid_cast<const BlocksMarshallingStep *>(node->step.get()))
           && !node->children.empty())
        node = node->children.front();

    if (auto * aggregating_step = validateAggregatingStep(node, /*final=*/ false))
        applyTopK(node, *aggregating_step, topKByAllKeys(aggregating_step->getDescription().keys.size(), limit, settings), settings, nodes);
}

}
