#include <algorithm>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block.h>
#include <Core/Names.h>
#include <Core/Settings.h>
#include <Databases/enableAllExperimentalSettings.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunctionAdaptors.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExtractExpressionInfoVisitor.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/misc.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/optimizePrewhere.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Storages/MergeTree/AlwaysTrueConditionsAnalyzer.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeWhereOptimizer.h>
#include <Storages/MergeTree/RPNBuilder.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Storages/StorageDummy.h>
#include <Storages/StorageMerge.h>
#include <Storages/ColumnsDescription.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Common/checkStackSize.h>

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
    extern const SettingsBool optimize_skip_always_true_conditions;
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

static void removeFromOutput(ActionsDAG & dag, const std::string & name)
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

/// An expensive function like `aiFilter` is stateful only to count its calls, so it may run on the rows that passed PREWHERE.
/// A lambda is stateful if any function in its body is, and expensive if any is, so it can be both while none of its functions is.
static bool isRowDependentFunction(const IFunctionBase & function)
{
    if (!function.isStateful())
        return false;
    if (!function.isExpensive())
        return true;
    if (const auto * expression = typeid_cast<const FunctionExpression *>(&function))
        return hasRowDependentFunctions(expression->getAcionsDAG());
    if (const auto * capture = typeid_cast<const FunctionCapture *>(&function))
        return hasRowDependentFunctions(capture->getAcionsDAG());
    return false;
}

bool hasRowDependentFunctions(const ActionsDAG & dag)
{
    return std::ranges::any_of(dag.getNodes(), [](const ActionsDAG::Node & node)
    {
        return !allNodeFunctions(node, [](const IFunctionBase & function) { return !isRowDependentFunction(function); });
    });
}

/// The reader fills the default of a column that is missing in a part, or NULL in it, after PREWHERE, on the rows that passed it.
/// Without `parts` any column may be missing.
static bool hasStatefulDefaultOfMissingColumn(
    const String & column_name,
    const StorageInMemoryMetadata & metadata,
    const RangesInDataParts * parts,
    const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot,
    const ContextPtr & context,
    ContextMutablePtr & defaults_context,
    NameSet & visited_columns)
{
    checkStackSize();

    const auto & columns = metadata.getColumns();
    auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name);
    String name_in_storage = column ? column->getNameInStorage() : column_name;
    if (!visited_columns.insert(name_in_storage).second)
        return false;

    auto column_default = columns.getDefault(name_in_storage);
    /// A virtual column can be computed from the columns of the table too.
    if (!column_default)
        column_default = metadata.virtuals.getDefault(name_in_storage);
    if (!column_default || !column_default->expression)
        return false;

    auto current_column = columns.tryGetPhysical(name_in_storage);

    /// Like the reader, find the column in the part, following pending renames and drops.
    auto is_read_without_default = [&](const auto & part)
    {
        String name_in_part = name_in_storage;
        if (mutations_snapshot)
        {
            /// Only renames and drops matter here, and data mutations may throw if they cannot be applied on fly.
            MutationCommands metadata_commands;
            for (const auto & command : mutations_snapshot->getOnFlyMutationCommandsForPart(part.data_part))
                if (AlterConversions::isSupportedMetadataMutation(command.type))
                    metadata_commands.push_back(command);

            AlterConversions conversions(metadata_commands, PatchPartsForReader{}, context);
            if (conversions.isColumnRenamed(name_in_storage))
                name_in_part = conversions.getColumnOldName(name_in_storage);
            if (conversions.isColumnDropped(name_in_part) || conversions.isColumnDropped(name_in_storage))
                return false;
        }

        auto column_in_part = part.data_part->getColumnsDescription().tryGetPhysical(name_in_part);
        if (!column_in_part)
            return false;

        /// Reading a Nullable column as a non-Nullable one replaces NULLs with the default.
        return !current_column || !isNullableOrLowCardinalityNullable(column_in_part->type)
            || isNullableOrLowCardinalityNullable(current_column->type);
    };
    if (parts && std::ranges::all_of(*parts, is_read_without_default))
        return false;

    /// Like the reader, check the default with all experimental settings on, since they may be disabled in the current context.
    if (!defaults_context)
    {
        defaults_context = Context::createCopy(context);
        enableAllExperimentalSettings(defaults_context);
    }

    /// Building a function of the default may throw, e.g. if the user has no privilege for it. The part may still be
    /// skipped by the primary key or a skip index, so keep the filter in WHERE and let the reader decide.
    TablesWithColumns tables;
    ExpressionInfoVisitor::Data expression_info{WithContext{defaults_context}, tables};
    try
    {
        ExpressionInfoVisitor(expression_info).visit(column_default->expression);
    }
    catch (const Exception &)
    {
        return true;
    }
    if (expression_info.is_stateful_function)
        return true;

    IdentifierNameSet identifiers;
    column_default->expression->collectIdentifierNames(identifiers);
    for (const auto & identifier : identifiers)
        if (hasStatefulDefaultOfMissingColumn(identifier, metadata, parts, mutations_snapshot, context, defaults_context, visited_columns))
            return true;

    return false;
}

bool hasStatefulDefaultOfMissingColumns(const ReadFromMergeTree & reading, const RangesInDataParts & parts, const Names & columns)
{
    const auto & metadata = *reading.getStorageSnapshot()->metadata;
    ContextMutablePtr defaults_context;
    NameSet visited_columns;
    return std::ranges::any_of(columns, [&](const String & column)
    {
        return hasStatefulDefaultOfMissingColumn(
            column, metadata, &parts, reading.getMutationsSnapshot(), reading.getContext(), defaults_context,
            visited_columns);
    });
}

/// A source other than `ReadFromMergeTree` does not tell which columns its files lack.
static bool hasStatefulDefaultOfColumns(const SourceStepWithFilter & reading, const Names & columns)
{
    const auto & metadata = *reading.getStorageSnapshot()->metadata;
    ContextMutablePtr defaults_context;
    NameSet visited_columns;
    return std::ranges::any_of(columns, [&](const String & column)
    {
        return hasStatefulDefaultOfMissingColumn(
            column, metadata, /* parts */ nullptr, /* mutations_snapshot */ nullptr, reading.getContext(), defaults_context,
            visited_columns);
    });
}

bool hasRowDependentFilters(const SourceStepWithFilterBase & read)
{
    const auto & row_level_filter = read.getRowLevelFilter();
    const auto & prewhere_info = read.getPrewhereInfo();
    return (row_level_filter && hasRowDependentFunctions(row_level_filter->actions))
        || (prewhere_info && hasRowDependentFunctions(prewhere_info->prewhere_actions));
}

/// Hashes a condition as `calculateHashTableCacheKeys` hashes PREWHERE to match the plans of automatic parallel replicas.
static UInt64 getConditionHashForPlanMatching(const ActionsDAG::Node & condition)
{
    SipHash hash;
    condition.updateHash(
        hash,
        /*build_independent=*/true,
        /*input_header=*/nullptr,
        /*with_variable_size_constant_values=*/false,
        /*for_autopr_plan_matching=*/true);
    return hash.get64();
}

/// The columns whose statistics order the conditions of the filter `filter_node` of the read. Empty if statistics are not used for that.
static Names getStatisticsColumns(const ReadFromMergeTree & reading, const ActionsDAG::Node & filter_node)
{
    const auto & context = reading.getContext();
    const auto & settings = context->getSettingsRef();
    if (!settings[Setting::use_statistics] || !settings[Setting::allow_reorder_prewhere_conditions]
        || !reading.getStorageMetadata()->hasStatistics())
        return {};

    /// The statistics of a NULL map are those of its parent column.
    const auto & metadata = reading.getStorageSnapshot()->metadata;
    const auto & table_columns = metadata->getColumns();
    auto declares_statistics = [&](const String & column)
    {
        const auto * description = table_columns.tryGet(column);
        if (!description && column.ends_with(".null"))
            description = table_columns.tryGet(column.substr(0, column.size() - std::string_view(".null").size()));
        return description && !description->statistics.empty();
    };

    /// Only a read column or the parent of a read NULL map: an expression named like a column is not that column.
    Names columns;
    const auto & queried_columns = reading.requiredSourceColumns();
    const NameSet read_columns(queried_columns.begin(), queried_columns.end());
    for (const auto & column : getColumnsUsedByEstimate(metadata, filter_node, context))
        if (read_columns.contains(column) || read_columns.contains(column + ".null"))
            columns.push_back(column);

    /// The estimator exists only with statistics, and its default estimates order the conditions that read none.
    /// So if the parts have no statistics of these columns, the statistics of the read columns are requested:
    /// here if none of them declares statistics, in `getSelectivityEstimator` if the parts have none of them.
    return std::ranges::none_of(columns, declares_statistics) ? queried_columns : columns;
}

/// `statistics_columns` are those of `getStatisticsColumns`. `pruned_parts` are the parts left after pruning, null if they are not known.
static ConditionSelectivityEstimatorPtr getSelectivityEstimator(
    const ReadFromMergeTree & reading,
    const ActionsDAG::Node & filter_node,
    const Names & statistics_columns,
    ReadFromMergeTree::PartsForPrewhere * pruned_parts)
{
    auto get_estimator = [&](const Names & columns) -> ConditionSelectivityEstimatorPtr
    {
        if (!pruned_parts)
            return reading.getConditionSelectivityEstimatorForPrewhere(columns, &filter_node);
        if (pruned_parts->use_statistics)
            return reading.getConditionSelectivityEstimator(columns, pruned_parts->parts);
        return nullptr;
    };

    /// A read too small to load the statistics of these columns is too small for the read columns as well.
    auto estimator = get_estimator(statistics_columns);
    if (estimator || (pruned_parts && !pruned_parts->use_statistics))
        return estimator;

    const auto & queried_columns = reading.requiredSourceColumns();
    NameSet other_columns(queried_columns.begin(), queried_columns.end());
    for (const auto & column : statistics_columns)
        other_columns.erase(column);

    /// A part can have statistics the table does not declare, e.g. one attached from another table.
    if (std::ranges::none_of(pruned_parts ? pruned_parts->parts : reading.getParts(),
            [&](const RangesInDataPart & part) { return part.data_part->mayHaveStatistics(other_columns); }))
        return nullptr;

    if (pruned_parts)
        *pruned_parts = reading.getPartsForPrewhere(&queried_columns);
    return get_estimator(queried_columns);
}

/// Tells whether a condition is true for all rows of at least one of `parts`. Such a part reads its PREWHERE without the condition,
/// see `MergeTreeReadPoolBase::proveAlwaysTrueConditions`, which is done under the same conditions. Empty if that is never done.
static MergeTreeWhereOptimizer::ConditionPredicate
getAlwaysTrueConditionPredicate(const ReadFromMergeTree & reading, const RangesInDataParts & parts)
{
    const auto context = reading.getContext();
    if (!context->getSettingsRef()[Setting::optimize_skip_always_true_conditions] || reading.getRowLevelFilter()
        || reading.getMergeTreeData().hasEnabledMaskingPolicies(context))
        return {};

    const auto mutations_snapshot = reading.getMutationsSnapshot();
    const bool use_statistics = !mutations_snapshot || (!mutations_snapshot->hasDataMutations() && !mutations_snapshot->hasPatchParts());
    return [&reading, &parts, context, mutations_snapshot, use_statistics](const ActionsDAG::Node & condition)
    {
        const AlwaysTrueConditionsAnalyzer analyzer(
            condition, reading.getStorageSnapshot()->metadata, reading.getMergeTreeData().getSettings(), context, use_statistics);
        if (!analyzer.hasCandidates())
            return false;
        return std::ranges::any_of(parts, [&](const RangesInDataPart & part)
        {
            const bool statistics_describe_read_values = use_statistics
                && !MergeTreeDataSelectExecutor::partHasPendingAlterOrMetadataMutations(part.data_part, mutations_snapshot);
            return analyzer.prove(*part.data_part, statistics_describe_read_values) != 0;
        });
    };
}

/// Chooses the conditions of the filter above the read to move to PREWHERE, and their order.
/// `is_always_true_in_some_part` is that of `getAlwaysTrueConditionPredicate`.
static MergeTreeWhereOptimizer::FilterActionsOptimizeResult runWhereOptimizer(
    const SourceStepWithFilter & source_step,
    const ActionsDAG & filter_dag,
    const String & filter_column_name,
    ReadFromMergeTree::PrewhereSizing sizing,
    const MergeTreeWhereOptimizer::ConditionPredicate & is_always_true_in_some_part)
{
    const auto & context = source_step.getContext();
    const auto & storage_snapshot = source_step.getStorageSnapshot();
    const auto & storage = storage_snapshot->storage;
    const auto existing_prewhere_info = source_step.getPrewhereInfo();

    MergeTreeWhereOptimizer where_optimizer{
        std::move(sizing.column_compressed_sizes),
        std::move(sizing.column_uncompressed_sizes),
        storage_snapshot,
        std::move(sizing.selectivity_estimator),
        source_step.requiredSourceColumns(),
        storage.supportedPrewhereColumns(),
        storage.supportedPrewhereColumnsIncludeSubcolumns(),
        getLogger("QueryPlanOptimizePrewhere")};

    /// The existing PREWHERE and the row policy observe the values of the columns they read
    /// before the moved conditions are applied, so these columns cannot be filtered during the scan.
    NameSet columns_read_before_filter;
    if (existing_prewhere_info)
        for (const auto & input : existing_prewhere_info->prewhere_actions.getInputs())
            columns_read_before_filter.insert(input->result_name);
    if (auto row_level_filter = source_step.getRowLevelFilter())
        for (const auto & input : row_level_filter->actions.getInputs())
            columns_read_before_filter.insert(input->result_name);
    /// `installTopKDynamicFilter` runs later and prepends `__topKFilter` to PREWHERE, so it reads its column too.
    String top_k_filter_column;
    if (const auto * reading = typeid_cast<const ReadFromMergeTree *>(&source_step); reading && reading->hasPendingTopKDynamicFilter())
    {
        const auto & column = reading->getTopKFilterInfo()->column_name;
        columns_read_before_filter.insert(column);
        /// Only then a condition on that column alone gets its own read step after `__topKFilter` (see `tryBuildPrewhereSteps`).
        if (context->getSettingsRef()[Setting::enable_multiple_prewhere_read_steps]
            && reading->canReadColumnsAhead({column}, reading->getParts()))
            top_k_filter_column = column;
    }

    return where_optimizer.optimize(
        filter_dag,
        filter_column_name,
        context,
        source_step.isQueryWithFinal(),
        columns_read_before_filter,
        top_k_filter_column,
        existing_prewhere_info ? &existing_prewhere_info->prewhere_actions : nullptr,
        is_always_true_in_some_part);
}

static bool canMoveToPrewhere(const SourceStepWithFilter & source_step)
{
    const auto & settings = source_step.getContext()->getSettingsRef();
    return settings[Setting::optimize_move_to_prewhere]
        && (!source_step.isQueryWithFinal() || settings[Setting::optimize_move_to_prewhere_if_final]);
}

Names getOrderOfPrewhereConditions(const ReadFromMergeTree & reading, const ActionsDAG & filter_dag, const String & filter_column_name)
{
    if (!canMoveToPrewhere(reading) || !reading.getContext()->getSettingsRef()[Setting::allow_reorder_prewhere_conditions])
        return {};

    /// The conditions are sized only over the parts left after pruning.
    if (!reading.getIndexes() && !reading.getAnalyzedResult())
        return {};

    const auto & filter_node = filter_dag.findInOutputs(filter_column_name);
    const auto conditions = ActionsDAG::extractConjunctionAtomsInWrittenOrder(&filter_node);
    if (conditions.size() < 2)
        return {};

    const auto statistics_columns = getStatisticsColumns(reading, filter_node);
    auto parts = reading.getPartsForPrewhere(statistics_columns.empty() ? nullptr : &statistics_columns);

    ReadFromMergeTree::PrewhereSizing sizing;
    for (const auto & [name, sizes] : reading.getColumnSizesForPrewhere(reading.requiredSourceColumns(), parts.parts))
    {
        sizing.column_compressed_sizes[name] = sizes.data_compressed;
        sizing.column_uncompressed_sizes[name] = sizes.data_uncompressed;
    }
    if (!statistics_columns.empty())
        sizing.selectivity_estimator = getSelectivityEstimator(reading, filter_node, statistics_columns, &parts);

    const auto optimize_result = runWhereOptimizer(
        reading, filter_dag, filter_column_name, std::move(sizing), getAlwaysTrueConditionPredicate(reading, parts.parts));

    Names order;
    for (const auto * condition : optimize_result.prewhere_nodes_list)
        order.push_back(condition->result_name);
    for (const auto * condition : conditions)
        if (!optimize_result.prewhere_nodes.contains(condition))
            order.push_back(condition->result_name);
    return order;
}

bool optimizePrewhere(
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
        return false;

    if (parent_node.children.size() != 1)
        return false;

    auto * child_node = parent_node.children.front();

    auto * source_step_with_filter = dynamic_cast<SourceStepWithFilter *>(child_node->step.get());
    if (!source_step_with_filter)
        return false;

    if (typeid_cast<ReadFromMerge *>(child_node->step.get()))
        return false;

    const auto & storage_snapshot = source_step_with_filter->getStorageSnapshot();
    const auto & storage = storage_snapshot->storage;
    if (!storage.canMoveConditionsToPrewhere())
        return false;

    const auto & context = source_step_with_filter->getContext();
    const auto & settings = context->getSettingsRef();

    PrewhereInfoPtr existing_prewhere_info = source_step_with_filter->getPrewhereInfo();
    if (existing_prewhere_info
        && (!settings[Setting::optimize_prewhere_after_pushdown] || !source_step_with_filter->canUpdatePrewhereInfoMultipleTimes()))
        return false;

    bool is_final = source_step_with_filter->isQueryWithFinal();
    if (!canMoveToPrewhere(*source_step_with_filter))
        return false;

    auto * read_from_merge_tree_step = typeid_cast<ReadFromMergeTree *>(child_node->step.get());

    /// If PREWHERE is deferred after FINAL, moving conditions cannot save any reads, and the moved conditions
    /// would escape the already-made deferral decision and run before a deferred row policy
    if (is_final && read_from_merge_tree_step && read_from_merge_tree_step->isPrewhereDeferredAfterFinal())
        return false;

    /// A stateful function in the filter expression would be calculated only on the rows that passed PREWHERE.
    if (hasRowDependentFunctions(filter_step->getExpression()))
        return false;

    const auto & queried_columns = source_step_with_filter->requiredSourceColumns();

    /// Statistics are only used to reorder conditions, so skip if there is just one.
    const auto & filter_root_node = filter_step->getExpression().findInOutputs(filter_step->getFilterColumnName());
    const bool has_multiple_conditions = filter_root_node.type == ActionsDAG::ActionType::FUNCTION
        && filter_root_node.function_base && filter_root_node.function_base->getName() == "and";

    Names statistics_columns;
    if (has_multiple_conditions && read_from_merge_tree_step)
        statistics_columns = getStatisticsColumns(*read_from_merge_tree_step, filter_root_node);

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

    /// Only the parts left after pruning are read, and building the default of a part that is not read may need privileges.
    if (read_from_merge_tree_step
        && hasStatefulDefaultOfMissingColumns(
            *read_from_merge_tree_step, use_pruned_parts ? prewhere_parts.parts : read_from_merge_tree_step->getParts(), queried_columns))
        return false;
    if (!read_from_merge_tree_step && hasStatefulDefaultOfColumns(*source_step_with_filter, queried_columns))
        return false;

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
            return false;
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
        return false;

    /// Without statistics for a small read, the conditions are ordered by the sizes of their columns.
    ConditionSelectivityEstimatorPtr selectivity_estimator;
    if (single_node_sizing)
        selectivity_estimator = single_node_sizing->selectivity_estimator;
    else if (!statistics_columns.empty())
        selectivity_estimator = getSelectivityEstimator(
            *read_from_merge_tree_step, filter_root_node, statistics_columns, use_pruned_parts ? &prewhere_parts : nullptr);

    /// Only the probe plan of automatic parallel replicas reads it.
    std::shared_ptr<ReadFromMergeTree::PrewhereSizing> sizing_for_probe;
    if (use_pruned_parts && settings[Setting::automatic_parallel_replicas_mode] != 0)
    {
        sizing_for_probe = std::make_shared<ReadFromMergeTree::PrewhereSizing>();
        sizing_for_probe->column_compressed_sizes = column_compressed_sizes;
        sizing_for_probe->column_uncompressed_sizes = column_uncompressed_sizes;
        sizing_for_probe->selectivity_estimator = selectivity_estimator;
        read_from_merge_tree_step->setPrewhereSizing(sizing_for_probe);
    }

    MergeTreeWhereOptimizer::ConditionPredicate is_always_true_in_some_part;
    if (single_node_sizing)
        is_always_true_in_some_part = [&single_node_sizing](const ActionsDAG::Node & condition)
        {
            return single_node_sizing->always_true_conditions.contains(getConditionHashForPlanMatching(condition));
        };
    else if (read_from_merge_tree_step)
        is_always_true_in_some_part = getAlwaysTrueConditionPredicate(
            *read_from_merge_tree_step, use_pruned_parts ? prewhere_parts.parts : read_from_merge_tree_step->getParts());

    if (is_always_true_in_some_part && sizing_for_probe)
        is_always_true_in_some_part
            = [sizing_for_probe, is_always_true = std::move(is_always_true_in_some_part)](const ActionsDAG::Node & condition)
        {
            if (!is_always_true(condition))
                return false;
            sizing_for_probe->always_true_conditions.insert(getConditionHashForPlanMatching(condition));
            return true;
        };

    auto optimize_result = runWhereOptimizer(
        *source_step_with_filter,
        filter_step->getExpression(),
        filter_step->getFilterColumnName(),
        {std::move(column_compressed_sizes), std::move(column_uncompressed_sizes), std::move(selectivity_estimator),
            /*always_true_conditions=*/ {}},
        is_always_true_in_some_part);

    if (optimize_result.prewhere_nodes.empty())
        return false;

    PrewhereInfoPtr prewhere_info = std::make_shared<PrewhereInfo>();
    bool fully_moved_to_prewhere = optimize_result.fully_moved_to_prewhere;
    ActionsDAG remaining_expr;
    if (is_final)
    {
        /// the merge sums or copies every column it gets, so prewhere computes only the conditions
        const ActionsDAG::NodeRawConstPtrs conditions(optimize_result.prewhere_nodes_list.begin(), optimize_result.prewhere_nodes_list.end());
        ColumnsWithTypeAndName condition_inputs;
        for (const auto & column : ActionsDAG::cloneSubDAG(conditions, false).getRequiredColumns())
            condition_inputs.emplace_back(nullptr, column.type, column.name);

        const auto & filter_column_name = filter_step->getFilterColumnName();
        const bool removes_filter = filter_step->removesFilterColumn();
        auto pushed = filter_step->getExpression().splitActionsForFilterPushDown(
            filter_column_name, removes_filter, conditions, condition_inputs);
        if (!pushed)
            return false;

        prewhere_info->need_filter = true;
        prewhere_info->prewhere_column_name = pushed->dag.getOutputs()[pushed->filter_pos]->result_name;
        prewhere_info->remove_prewhere_column = pushed->remove_filter;
        prewhere_info->prewhere_actions = std::move(pushed->dag);

        remaining_expr = std::move(filter_step->getExpression());
        fully_moved_to_prewhere = pushed->is_filter_const_after_push_down || !remaining_expr.tryFindInOutputs(filter_column_name);

        /// a kept filter column stays a full column for the steps above
        if (!fully_moved_to_prewhere && !removes_filter
            && !isColumnConst(*filter_step->getOutputHeader()->getByName(filter_column_name).column)
            && isColumnConst(*remaining_expr.updateHeader(*filter_step->getInputHeaders().front()).getByName(filter_column_name).column))
            remaining_expr.addOrReplaceInOutputs(remaining_expr.materializeNode(remaining_expr.findInOutputs(filter_column_name), false));
    }
    else
    {
        remaining_expr = splitAndFillPrewhereInfo(
            prewhere_info,
            fully_moved_to_prewhere && filter_step->removesFilterColumn(),
            std::move(filter_step->getExpression()),
            filter_step->getFilterColumnName(),
            optimize_result.prewhere_nodes,
            optimize_result.prewhere_nodes_list);
    }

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
    if (!fully_moved_to_prewhere)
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

    const bool left_filter_above_final = is_final && !fully_moved_to_prewhere;
    if (!remove_unused_columns)
        return left_filter_above_final;

    /// Keep the outputs as they are, and prune what the new step and the read below it no longer need. A column the
    /// read keeps anyway - `ReadFromMergeTree` with FINAL keeps the sorting key for the merge - is consumed by the step.
    removeUnusedColumns(parent_node, RemoveUnusedColumnsMode::Local);
#if defined(DEBUG_OR_SANITIZER_BUILD)
    assertBlocksHaveEqualStructure(
        *source_step_with_filter->getOutputHeader(),
        *parent_node.step->getInputHeaders()[0],
        "after removing unused columns in optimizePrewhere");
#endif
    return left_filter_above_final;
}

bool tryMoveFilterToPrewhere(QueryPlan::Node & node, QueryPlan::Nodes & nodes)
{
    /// Of the filters only the `WHERE` of the query of a view is merged. A row policy or an additional filter must see the rows first.
    auto is_child_where = [&] { return node.children.size() == 1 && node.children.front()->step->getStepDescription() == "WHERE"; };
    while (tryMergeExpressions(&node, nodes, {}) || (is_child_where() && tryMergeFilters(&node, nodes, {})))
    {
    }

    if (node.children.size() != 1)
        return false;

    /// A table without data is not read at all.
    const auto & child_step = node.children.front()->step;
    if (typeid_cast<const ReadNothingStep *>(child_step.get()))
        return true;

    auto * source = dynamic_cast<SourceStepWithFilter *>(child_step.get());
    if (!source || source->getPrewhereInfo() || source->isQueryWithFinal())
        return false;

    const auto & storage_snapshot = source->getStorageSnapshot();
    const auto & storage = storage_snapshot->storage;
    if (!storage.canMoveConditionsToPrewhere())
        return false;

    /// A function that depends on other rows, like `rowNumberInAllBlocks`, would see only the rows that pass the filter.
    auto & filter_step = typeid_cast<FilterStep &>(*node.step);
    auto & dag = filter_step.getExpression();
    if (dag.hasArrayJoin() || isSensitiveToEvaluationCount(dag))
        return false;

    const auto & condition = dag.findInOutputs(filter_step.getFilterColumnName());
    if (const auto supported_columns = storage.supportedPrewhereColumns())
        for (const auto * input : ActionsDAG::cloneSubDAG({&condition}, false).getInputs())
            if (!prewhereSupportedColumnsContain(*supported_columns,
                    storage.supportedPrewhereColumnsIncludeSubcolumns(), storage_snapshot->metadata->getColumns(), input->result_name))
                return false;

    auto prewhere_info = std::make_shared<PrewhereInfo>();
    auto remaining_expression = splitAndFillPrewhereInfo(
        prewhere_info, filter_step.removesFilterColumn(), std::move(dag), filter_step.getFilterColumnName(), {&condition}, {&condition});
    source->updatePrewhereInfo(prewhere_info);

    auto expression_step = std::make_unique<ExpressionStep>(source->getOutputHeader(), std::move(remaining_expression));
    expression_step->setStepDescription(filter_step);
    node.step = std::move(expression_step);
    return true;
}

}

}
