#include <algorithm>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block.h>
#include <Core/Names.h>
#include <Core/Settings.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/IFunctionAdaptors.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Interpreters/Context.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/misc.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/optimizePrewhere.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Storages/MergeTree/MergeTreeWhereOptimizer.h>
#include <Storages/MergeTree/RPNBuilder.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Storages/StorageDummy.h>
#include <Storages/StorageMerge.h>
#include <Storages/VirtualColumnUtils.h>
#include <Common/Exception.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_calculating_subcolumns_sizes_for_merge_tree_reading;
    extern const SettingsBool allow_reorder_prewhere_conditions;
    extern const SettingsUInt64 automatic_parallel_replicas_mode;
    extern const SettingsBool enable_multiple_prewhere_read_steps;
    extern const SettingsBool optimize_move_to_prewhere;
    extern const SettingsBool optimize_move_to_prewhere_if_final;
    extern const SettingsBool optimize_prewhere_after_pushdown;
    extern const SettingsBool use_query_condition_cache;
    extern const SettingsBool use_statistics;
    extern const SettingsBool vector_search_with_rescoring;
}

namespace QueryPlanOptimizations
{

/// The only input `node` reads, or an empty string if it reads none or several.
static String getSingleInputName(const ActionsDAG::Node & node)
{
    String name;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    ActionsDAG::NodeRawConstPtrs stack{&node};
    while (!stack.empty())
    {
        const auto * current = stack.back();
        stack.pop_back();
        if (!visited.insert(current).second)
            continue;
        if (current->type == ActionsDAG::ActionType::INPUT)
        {
            if (!name.empty() && name != current->result_name)
                return {};
            name = current->result_name;
        }
        stack.insert(stack.end(), current->children.begin(), current->children.end());
    }
    return name;
}

/// The columns whose statistics the estimates of `predicate` and of its parts can read.
static NameSet getColumnsUsedByEstimate(const StorageMetadataPtr & metadata, const ActionsDAG::Node & predicate, const ContextPtr & context)
{
    using RPNElement = ConditionSelectivityEstimator::RPNElement;

    /// `finalize` reads the statistics of the columns of the atoms, and `IN` those of its left-hand column only if its set
    /// is built. The set is not read here.
    const ConditionSelectivityEstimator estimator(context);
    NameSet columns;
    auto extract_atom = [&](const RPNBuilderTreeNode & node, RPNElement & out)
    {
        if (auto func = node.toFunctionNodeOrNull(); func && func->getArgumentsSize() == 2
            && functionIsInOperator(func->getFunctionName()) && ConditionSelectivityEstimator::atom_map.contains(func->getFunctionName()))
        {
            const auto rhs = func->getArgumentAt(1);
            const auto future_set = rhs.isConstant() ? rhs.tryGetPreparedSet() : nullptr;
            const auto lhs_name = func->getArgumentAt(0).getColumnName();
            if (future_set && future_set->get() && (!metadata || metadata->getColumns().tryGet(lhs_name)))
                columns.insert(lhs_name);
            return false;
        }

        /// A comparison of an expression of one column with a constant can be decided by the bounds of that column.
        if (auto func = node.toFunctionNodeOrNull(); func && func->getArgumentsSize() == 2
            && ConditionSelectivityEstimator::atom_map.contains(func->getFunctionName())
            && (func->getArgumentAt(0).isConstant() || func->getArgumentAt(1).isConstant()))
        {
            if (auto name = getSingleInputName(*node.getDAGNode()); !name.empty())
                columns.insert(std::move(name));
        }
        return estimator.extractAtomFromTree(metadata, node, out);
    };

    const auto rpn = RPNBuilder<RPNElement>(RPNBuilderTreeNode(&predicate, context), extract_atom).extractRPN();
    for (const auto & element : rpn)
    {
        for (const auto & [column, _] : element.column_ranges)
            columns.insert(column);
        for (const auto & [column, _] : element.column_not_ranges)
            columns.insert(column);
        columns.insert(element.null_check_columns.begin(), element.null_check_columns.end());
        columns.insert(element.not_null_check_columns.begin(), element.not_null_check_columns.end());
    }
    return columns;
}

static void removeFromOutput(ActionsDAG & dag, const std::string name)
{
    const auto * node = &dag.findInOutputs(name);
    auto & outputs = dag.getOutputs();
    for (size_t i = 0; i < outputs.size(); ++i)
    {
        if (node == outputs[i])
        {
            outputs.erase(outputs.begin() + i);
            return;
        }
    }
}

static bool shouldSuppressPrewhereForVectorSearch(const ReadFromMergeTree & read_from_merge_tree_step, const Settings & settings)
{
    if (!read_from_merge_tree_step.getVectorSearchParameters().has_value())
        return false;

    if (read_from_merge_tree_step.isParallelReadingFromReplicas())
        return false;

    auto analyzed_result = read_from_merge_tree_step.getAnalyzedResult();
    analyzed_result = analyzed_result ? analyzed_result : read_from_merge_tree_step.selectRangesToRead();
    if (!analyzed_result)
        return false;

    if (settings[Setting::vector_search_with_rescoring])
    {
        if (read_from_merge_tree_step.isQueryWithFinal())
            return false;

        for (const auto & part_with_ranges : analyzed_result->parts_with_ranges)
        {
            if (!part_with_ranges.ranges.empty() && !part_with_ranges.read_hints.vector_search_results.has_value())
                return false;
        }

        return true;
    }

    for (const auto & part_with_ranges : analyzed_result->parts_with_ranges)
    {
        if (!part_with_ranges.ranges.empty()
            && (!part_with_ranges.read_hints.vector_search_results.has_value()
                || !part_with_ranges.read_hints.vector_search_results->distances.has_value()))
        {
            return false;
        }
    }

    return true;
}

ActionsDAG splitAndFillPrewhereInfo(
    PrewhereInfoPtr & prewhere_info,
    bool remove_prewhere_column,
    ActionsDAG filter_expression,
    const String & filter_column_name,
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & prewhere_nodes,
    const ListWithMemoryTracking<const ActionsDAG::Node *> & prewhere_nodes_list)
{
    prewhere_info->need_filter = true;
    prewhere_info->remove_prewhere_column = remove_prewhere_column;

    if (prewhere_info->remove_prewhere_column)
    {
        removeFromOutput(filter_expression, filter_column_name);
        auto & outputs = filter_expression.getOutputs();
        size_t size = outputs.size();
        outputs.insert(outputs.end(), prewhere_nodes.begin(), prewhere_nodes.end());
        filter_expression.removeUnusedActions(false);
        outputs.resize(size);
    }

    auto split_result = filter_expression.split(prewhere_nodes, true, true);

    /// This is the leak of abstraction.
    /// Split actions may have inputs which are needed only for PREWHERE.
    /// This is fine for ActionsDAG to have such a split, but it breaks defaults calculation.
    ///
    /// See 00950_default_prewhere for example.
    /// Table has structure `APIKey UInt8, SessionType UInt8` and default `OperatingSystem = SessionType+1`
    /// For a query with `SELECT OperatingSystem WHERE APIKey = 42 AND SessionType = 42` we push everything to PREWHERE
    /// and columns APIKey, SessionType are removed from inputs (cause only OperatingSystem is needed).
    /// However, column OperatingSystem is calculated after PREWHERE stage, based on SessionType value.
    /// If column SessionType is removed by PREWHERE actions, we use zero as default, and get a wrong result.
    ///
    /// So, here we restore removed inputs for PREWHERE actions
    {
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> first_outputs(
            split_result.first.getOutputs().begin(), split_result.first.getOutputs().end());
        for (const auto * input : split_result.first.getInputs())
        {
            if (!first_outputs.contains(input))
            {
                split_result.first.getOutputs().push_back(input);
                /// Add column to second actions as input.
                /// Do not add it to result, so it would be removed.
                split_result.second.addInput(input->result_name, input->result_type);
            }
        }
    }

    ActionsDAG::NodeRawConstPtrs conditions;
    conditions.reserve(split_result.split_nodes_mapping.size());
    for (const auto * condition : prewhere_nodes_list)
        conditions.push_back(split_result.split_nodes_mapping.at(condition));

    prewhere_info->prewhere_actions = std::move(split_result.first);

    if (conditions.size() == 1)
    {
        prewhere_info->prewhere_column_name = conditions.front()->result_name;
        if (prewhere_info->remove_prewhere_column)
        {
            /// If the prewhere column is removed, then let's add it back. If it is already in the outputs,
            /// that means the prewhere column is needed later, so let's keep it.
            auto & outputs = prewhere_info->prewhere_actions.getOutputs();
            if (std::find(outputs.begin(), outputs.end(), conditions.front()) == outputs.end())
                outputs.push_back(conditions.front());
            else
                prewhere_info->remove_prewhere_column = false;
        }
    }
    else
    {
        prewhere_info->remove_prewhere_column = true;

        FunctionOverloadResolverPtr func_builder_and = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());
        const auto * node = &prewhere_info->prewhere_actions.addFunction(func_builder_and, std::move(conditions), {});
        prewhere_info->prewhere_column_name = node->result_name;
        prewhere_info->prewhere_actions.getOutputs().push_back(node);
    }

    return std::move(split_result.second);
}

/// Hash of `node` that does not depend on the names the node reads through.
static std::optional<UInt64> getNormalizedHash(const ActionsDAG::Node * node)
{
    auto dag = ActionsDAG::cloneSubDAG({node}, /*remove_aliases=*/ true);
    for (const auto & dag_node : dag.getNodes())
        if (dag_node.type == ActionsDAG::ActionType::ARRAY_JOIN || dag_node.type == ActionsDAG::ActionType::PLACEHOLDER)
            return {};

    auto normalized = ActionsDAG::buildFilterActionsDAG(dag.getOutputs(), {});
    if (!normalized || normalized->getOutputs().size() != 1)
        return {};
    return normalized->getOutputs()[0]->getHash();
}

static void setQueryConditionCacheAttribution(
    PrewhereInfo & prewhere_info, const ReadFromMergeTree & read_from_merge_tree_step, const Settings & settings)
{
    if (!settings[Setting::use_query_condition_cache] || read_from_merge_tree_step.isSelectedForTopKFilterOptimization()
        || read_from_merge_tree_step.getVectorSearchParameters().has_value())
        return;

    const auto & query_info = read_from_merge_tree_step.getQueryInfo();
    const auto & filter_actions_dag = query_info.filter_actions_dag;
    if (!filter_actions_dag || query_info.isFinal()
        || ReadFromMergeTree::filterDependsOnNonDeterministicVirtuals(read_from_merge_tree_step.getStorageMetadata()->virtuals, query_info))
        return;

    const auto & outputs = filter_actions_dag->getOutputs();
    if (outputs.size() != 1 || !VirtualColumnUtils::isDeterministic(outputs.front()))
        return;

    const auto & condition_root = prewhere_info.prewhere_actions.findInOutputs(prewhere_info.prewhere_column_name);
    if (condition_root.type != ActionsDAG::ActionType::FUNCTION || condition_root.function_base->getName() != "and")
        return;

    UnorderedSetWithMemoryTracking<UInt64> filter_atom_hashes;
    for (const auto * atom : ActionsDAG::extractConjunctionAtoms(outputs.front()))
        if (auto hash = getNormalizedHash(atom))
            filter_atom_hashes.insert(*hash);

    VectorWithMemoryTracking<UInt64> conjunct_hashes;
    for (const auto * conjunct : condition_root.children)
    {
        if (!VirtualColumnUtils::isDeterministic(conjunct))
            break;
        auto hash = getNormalizedHash(conjunct);
        if (!hash || !filter_atom_hashes.contains(*hash))
            break;
        conjunct_hashes.push_back(conjunct->getHash());
    }

    if (conjunct_hashes.empty() || conjunct_hashes.size() == condition_root.children.size())
        return;

    prewhere_info.query_condition_cache_attribution = PrewhereInfo::QueryConditionCacheAttribution{
        .key = queryConditionCacheHash(outputs.front()->getHash(), queryConditionCacheSettingsSalt(settings)),
        .condition = filter_actions_dag->getNames()[0],
        .conjunct_hashes = std::move(conjunct_hashes),
    };
}

void optimizePrewhere(
    QueryPlan::Node & parent_node,
    const bool remove_unused_columns,
    const bool suppress_for_vector_search,
    const FindSingleNodeRead * find_single_node_read)
{
    /// Assume that there are at least 2 nodes:
    /// 1. FilterNode - parent_node
    /// 2. SourceStepWithFilterNode - child_node

    /// TODO: We can also check for UnionStep, such as StorageBuffer and local distributed plans.
    auto * filter_step = typeid_cast<FilterStep *>(parent_node.step.get());
    if (!filter_step)
        return;

    if (parent_node.children.size() != 1)
        return;

    auto * child_node = parent_node.children.front();

    auto * source_step_with_filter = dynamic_cast<SourceStepWithFilter *>(child_node->step.get());
    if (!source_step_with_filter)
        return;

    if (typeid_cast<ReadFromMerge *>(child_node->step.get()))
        return;

    const auto & storage_snapshot = source_step_with_filter->getStorageSnapshot();
    const auto & storage = storage_snapshot->storage;
    if (!storage.canMoveConditionsToPrewhere())
        return;

    const auto & context = source_step_with_filter->getContext();
    const auto & settings = context->getSettingsRef();

    PrewhereInfoPtr existing_prewhere_info = source_step_with_filter->getPrewhereInfo();
    if (existing_prewhere_info
        && (!settings[Setting::optimize_prewhere_after_pushdown] || !source_step_with_filter->canUpdatePrewhereInfoMultipleTimes()))
        return;

    bool is_final = source_step_with_filter->isQueryWithFinal();
    bool optimize = settings[Setting::optimize_move_to_prewhere] && (!is_final || settings[Setting::optimize_move_to_prewhere_if_final]);
    if (!optimize)
        return;

    auto * read_from_merge_tree_step = typeid_cast<ReadFromMergeTree *>(child_node->step.get());

    /// If PREWHERE is deferred after FINAL, moving conditions cannot save any reads, and the moved conditions
    /// would escape the already-made deferral decision and run before a deferred row policy
    if (is_final && read_from_merge_tree_step && read_from_merge_tree_step->isPrewhereDeferredAfterFinal())
        return;

    const auto & queried_columns = source_step_with_filter->requiredSourceColumns();

    /// Statistics are only used to reorder conditions, so skip if there is just one.
    const auto & filter_root_node = filter_step->getExpression().findInOutputs(filter_step->getFilterColumnName());
    const bool has_multiple_conditions = filter_root_node.type == ActionsDAG::ActionType::FUNCTION
        && filter_root_node.function_base && filter_root_node.function_base->getName() == "and";

    /// The statistics of a NULL map are those of its parent column.
    const auto & table_columns = storage_snapshot->metadata->getColumns();
    auto declares_statistics = [&](const String & column)
    {
        const auto * description = table_columns.tryGet(column);
        if (!description && column.ends_with(".null"))
            description = table_columns.tryGet(column.substr(0, column.size() - std::string_view(".null").size()));
        return description && !description->statistics.empty();
    };

    Names statistics_columns;
    if (has_multiple_conditions && read_from_merge_tree_step && settings[Setting::use_statistics]
        && settings[Setting::allow_reorder_prewhere_conditions] && read_from_merge_tree_step->getStorageMetadata()->hasStatistics())
    {
        const auto columns = getColumnsUsedByEstimate(storage_snapshot->metadata, filter_root_node, context);
        /// Only a read column or the parent of a read NULL map: an expression named like a column is not that column.
        const NameSet read_columns(queried_columns.begin(), queried_columns.end());
        for (const auto & column : columns)
            if (read_columns.contains(column) || read_columns.contains(column + ".null"))
                statistics_columns.push_back(column);

        /// The estimator exists only with statistics, and its default estimates order the conditions that read none.
        /// So if the parts have no statistics of these columns, the statistics of the read columns are requested:
        /// here if none of them declares statistics, below if the parts have none of them.
        if (std::ranges::none_of(statistics_columns, declares_statistics))
            statistics_columns = queried_columns;
    }

    /// A read analyzed by indexes sizes the conditions over the parts left. A read of the probe plan of automatic parallel
    /// replicas has no index analysis of its own: sized over whole parts, its conditions could come out unlike those of
    /// the single-node read it stands for, and the plans would not match, so it takes what that read ordered its own by.
    /// Any other read keeps the column sizes of the whole table.
    const bool use_pruned_parts = read_from_merge_tree_step
        && (read_from_merge_tree_step->getIndexes() || read_from_merge_tree_step->getAnalyzedResult());
    std::shared_ptr<const ReadFromMergeTree::PrewhereSizing> single_node_sizing;
    if (read_from_merge_tree_step && !use_pruned_parts && find_single_node_read && *find_single_node_read)
        if (const auto * single_node_read = (*find_single_node_read)(*read_from_merge_tree_step))
            single_node_sizing = single_node_read->getPrewhereSizing();
    ReadFromMergeTree::PartsForPrewhere prewhere_parts;
    if (use_pruned_parts)
        prewhere_parts = read_from_merge_tree_step->getPartsForPrewhere(statistics_columns.empty() ? nullptr : &statistics_columns);
    UnorderedMapWithMemoryTracking<std::string, UInt64> column_compressed_sizes;
    UnorderedMapWithMemoryTracking<std::string, UInt64> column_uncompressed_sizes;
    if (single_node_sizing)
    {
        column_compressed_sizes = single_node_sizing->column_compressed_sizes;
        column_uncompressed_sizes = single_node_sizing->column_uncompressed_sizes;
    }
    else
    {
        auto column_sizes = use_pruned_parts
            ? read_from_merge_tree_step->getColumnSizesForPrewhere(queried_columns, prewhere_parts.parts)
            : storage.getColumnSizes(queried_columns, settings[Setting::allow_calculating_subcolumns_sizes_for_merge_tree_reading]);
        if (column_sizes.empty())
            return;
        for (const auto & [name, sizes] : column_sizes)
        {
            column_compressed_sizes[name] = sizes.data_compressed;
            column_uncompressed_sizes[name] = sizes.data_uncompressed;
        }
    }

    /// These two optimizations conflict:
    /// - vector search lookups
    /// - PREWHERE
    /// The former is more impactful, therefore disable PREWHERE if the vector
    /// second pass can actually use the vector-search read hints.
    if (suppress_for_vector_search && read_from_merge_tree_step && shouldSuppressPrewhereForVectorSearch(*read_from_merge_tree_step, settings))
        return;

    /// Without statistics for a small read, the conditions are ordered by the sizes of their columns.
    ConditionSelectivityEstimatorPtr selectivity_estimator;
    if (single_node_sizing)
    {
        selectivity_estimator = single_node_sizing->selectivity_estimator;
    }
    else if (has_multiple_conditions && read_from_merge_tree_step && !statistics_columns.empty())
    {
        auto get_estimator = [&](const Names & columns) -> ConditionSelectivityEstimatorPtr
        {
            if (!use_pruned_parts)
                return read_from_merge_tree_step->getConditionSelectivityEstimatorForPrewhere(columns, &filter_root_node);
            if (prewhere_parts.use_statistics)
                return read_from_merge_tree_step->getConditionSelectivityEstimator(columns, prewhere_parts.parts);
            return nullptr;
        };
        selectivity_estimator = get_estimator(statistics_columns);

        /// A read too small to load the statistics of these columns is too small for the read columns as well.
        if (!selectivity_estimator && (!use_pruned_parts || prewhere_parts.use_statistics))
        {
            NameSet other_columns(queried_columns.begin(), queried_columns.end());
            for (const auto & column : statistics_columns)
                other_columns.erase(column);

            /// A part can have statistics the table does not declare, e.g. one attached from another table.
            if (std::ranges::any_of(use_pruned_parts ? prewhere_parts.parts : read_from_merge_tree_step->getParts(),
                    [&](const RangesInDataPart & part) { return part.data_part->mayHaveStatistics(other_columns); }))
            {
                if (use_pruned_parts)
                    prewhere_parts = read_from_merge_tree_step->getPartsForPrewhere(&queried_columns);
                selectivity_estimator = get_estimator(queried_columns);
            }
        }
    }

    /// Only the probe plan of automatic parallel replicas reads it.
    if (use_pruned_parts && settings[Setting::automatic_parallel_replicas_mode] != 0)
        read_from_merge_tree_step->setPrewhereSizing(
            std::make_shared<ReadFromMergeTree::PrewhereSizing>(column_compressed_sizes, column_uncompressed_sizes, selectivity_estimator));

    MergeTreeWhereOptimizer where_optimizer{
        std::move(column_compressed_sizes),
        std::move(column_uncompressed_sizes),
        storage_snapshot,
        std::move(selectivity_estimator),
        queried_columns,
        storage.supportedPrewhereColumns(),
        storage.supportedPrewhereColumnsIncludeSubcolumns(),
        getLogger("QueryPlanOptimizePrewhere")};

    /// The existing PREWHERE and the row policy observe the values of the columns they read
    /// before the moved conditions are applied, so these columns cannot be filtered during the scan.
    NameSet columns_read_before_filter;
    if (existing_prewhere_info)
        for (const auto & input : existing_prewhere_info->prewhere_actions.getInputs())
            columns_read_before_filter.insert(input->result_name);
    if (auto row_level_filter = source_step_with_filter->getRowLevelFilter())
        for (const auto & input : row_level_filter->actions.getInputs())
            columns_read_before_filter.insert(input->result_name);
    /// `installTopKDynamicFilter` runs later and prepends `__topKFilter` to PREWHERE, so it reads its column too.
    String top_k_filter_column;
    if (read_from_merge_tree_step && read_from_merge_tree_step->hasPendingTopKDynamicFilter())
    {
        const auto & column = read_from_merge_tree_step->getTopKFilterInfo()->column_name;
        columns_read_before_filter.insert(column);
        /// Only then a condition on that column alone gets its own read step after `__topKFilter` (see `tryBuildPrewhereSteps`).
        if (settings[Setting::enable_multiple_prewhere_read_steps]
            && read_from_merge_tree_step->canReadColumnsAhead({column}, read_from_merge_tree_step->getParts()))
            top_k_filter_column = column;
    }

    auto optimize_result = where_optimizer.optimize(filter_step->getExpression(),
        filter_step->getFilterColumnName(),
        source_step_with_filter->getContext(),
        is_final,
        columns_read_before_filter,
        top_k_filter_column);

    if (optimize_result.prewhere_nodes.empty())
        return;

    PrewhereInfoPtr prewhere_info = std::make_shared<PrewhereInfo>();

    auto remaining_expr = splitAndFillPrewhereInfo(
        prewhere_info,
        optimize_result.fully_moved_to_prewhere && filter_step->removesFilterColumn(),
        std::move(filter_step->getExpression()),
        filter_step->getFilterColumnName(),
        optimize_result.prewhere_nodes,
        optimize_result.prewhere_nodes_list);

    if (!existing_prewhere_info && read_from_merge_tree_step)
        setQueryConditionCacheAttribution(*prewhere_info, *read_from_merge_tree_step, settings);

    if (existing_prewhere_info)
    {
        const bool existing_removable = existing_prewhere_info->remove_prewhere_column;
        const bool new_removable = prewhere_info->remove_prewhere_column;

        ActionsDAG combined = std::move(existing_prewhere_info->prewhere_actions);
        const auto * existing_filter_node = &combined.findInOutputs(existing_prewhere_info->prewhere_column_name);

        ActionsDAG::NodeRawConstPtrs new_outputs_in_combined;
        combined.mergeNodes(std::move(prewhere_info->prewhere_actions), &new_outputs_in_combined);

        const ActionsDAG::Node * new_filter_node = nullptr;
        for (const auto * node : new_outputs_in_combined)
        {
            if (node->result_name == prewhere_info->prewhere_column_name)
            {
                new_filter_node = node;
                break;
            }
        }

        FunctionOverloadResolverPtr func_builder_and
            = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());
        const auto * and_node = &combined.addFunction(func_builder_and, {existing_filter_node, new_filter_node}, {});

        auto & outputs = combined.getOutputs();
        for (const auto * node : new_outputs_in_combined)
            if (std::ranges::find(outputs, node) == outputs.end())
                outputs.push_back(node);

        const bool same_filter = existing_filter_node == new_filter_node;
        if (existing_removable && (!same_filter || new_removable))
            std::erase(outputs, existing_filter_node);
        if (new_removable && !same_filter)
            std::erase(outputs, new_filter_node);

        outputs.push_back(and_node);

        prewhere_info->prewhere_actions = std::move(combined);
        prewhere_info->prewhere_column_name = and_node->result_name;
        prewhere_info->remove_prewhere_column = true;
        prewhere_info->need_filter = existing_prewhere_info->need_filter || prewhere_info->need_filter;
    }

    source_step_with_filter->updatePrewhereInfo(prewhere_info);

    QueryPlanStepPtr new_step;
    if (!optimize_result.fully_moved_to_prewhere)
    {
        auto new_filter_step = std::make_unique<FilterStep>(
            source_step_with_filter->getOutputHeader(),
            std::move(remaining_expr),
            filter_step->getFilterColumnName(),
            filter_step->removesFilterColumn());
        new_filter_step->setOptimizeConstantColumnsAfterFilter(filter_step->getOptimizeConstantColumnsAfterFilter());
        new_step = std::move(new_filter_step);
    }
    else
    {
        /// Have to keep this expression to change column names to column identifiers
        new_step = std::make_unique<ExpressionStep>(
            source_step_with_filter->getOutputHeader(),
            std::move(remaining_expr));
    }

    new_step->setStepDescription(*filter_step);
    parent_node.step = std::move(new_step);

    if (!remove_unused_columns)
        return;

    /// Keep the outputs as they are, and prune what the new step and the read below it no longer need. A column the
    /// read keeps anyway - `ReadFromMergeTree` with FINAL keeps the sorting key for the merge - is consumed by the step.
    removeUnusedColumns(parent_node, RemoveUnusedColumnsMode::Local);
#if defined(DEBUG_OR_SANITIZER_BUILD)
    assertBlocksHaveEqualStructure(
        *source_step_with_filter->getOutputHeader(),
        *parent_node.step->getInputHeaders()[0],
        "after removing unused columns in optimizePrewhere");
#endif
}

}

}
