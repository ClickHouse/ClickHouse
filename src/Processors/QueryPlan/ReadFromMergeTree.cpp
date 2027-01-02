#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <Common/quoteString.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/StackWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Processors/QueryPlan/Serialization.h>
#include <base/arithmeticOverflow.h>
#include <base/sort.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnSet.h>

#include <Access/ContextAccess.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Core/Names.h>
#include <Core/DistributedExecutionFormats.h>
#include <Core/ParallelReplicasProtocolDefines.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/hasNullable.h>
#include <Formats/FormatSettings.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <Functions/indexHint.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Interpreters/Cache/QueryConditionCacheTimeConditions.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/ClusterProxy/distributedIndexAnalysis.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/StorageProxy.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Interpreters/MaterializedColumnDependencies.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Parsers/ASTAlterQuery.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Interpreters/PredicateStatisticsLog.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Planner/Utils.h>
#include <Interpreters/parseIdentifiersOrStringLiteralsWithSettings.h>
#include <Processors/ConcatProcessor.h>
#include <Processors/Merges/MergingSortedTransform.h>
#include <Processors/QueryPlan/IParameterLookup.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/LazilyReadFromMergeTree.h>
#include <Processors/QueryPlan/MergeTreeFinalMerge.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/PartsSplitter.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/FilterTransform.h>
#include <Processors/Transforms/LazyMaterializingTransform.h>
#include <Processors/Transforms/MergeSortingTransform.h>
#include <Processors/Transforms/PartialSortingTransform.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/Transforms/ReverseTransform.h>
#include <Processors/Transforms/VirtualRowTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeBlockReadUtils.h>
#include <Storages/MergeTree/ConditionTemplate.h>
#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
#include <Storages/MergeTree/MergeTreeIndexMinMax.h>
#include <Storages/MergeTree/MergeTreeIndexReadResultPool.h>
#include <Storages/MergeTree/MergeTreeIndexVectorSimilarity.h>
#include <Storages/MergeTree/MergeTreePrefetchedReadPool.h>
#include <Storages/MergeTree/MergeTreeReadPool.h>
#include <Storages/MergeTree/MergeTreeSplitPrewhereIntoReadSteps.h>
#include <Storages/MergeTree/IndexReadRangesRefiner.h>
#include <Storages/MergeTree/MergeTreeReadPoolInOrder.h>
#include <Storages/MergeTree/MergeTreeReadPoolParallelReplicas.h>
#include <Storages/MergeTree/MergeTreeReadPoolParallelReplicasInOrder.h>
#include <Storages/MergeTree/MergeTreeReadPoolProjectionIndex.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeSource.h>
#include <Storages/MergeTree/QueryConditionCacheReadRangesRefiner.h>
#include <Storages/MergeTree/RuntimeFilterReadRangesRefiner.h>
#include <Storages/MergeTree/SealGatedReadTransform.h>
#include <Processors/Transforms/CopyTransform.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/MergeTreeWhereOptimizer.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/MergeTree/RequestResponse.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapSnapshot.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Storages/Statistics/StatisticsPartPruner.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/VirtualColumnUtils.h>
#include <Common/CurrentThread.h>
#include <Common/DateLUT.h>
#include <Common/FailPoint.h>
#include <Common/JSONBuilder.h>
#include <Common/Logger.h>
#include <Common/SipHash.h>
#include <Common/checkStackSize.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>
#include <Common/DateLUTImpl.h>

#include <algorithm>
#include <iterator>
#include <memory>
#include <set>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <cmath>
#include <limits>

#include <city.h>

#include <boost/functional/hash.hpp>

#include <fmt/ranges.h>

#include "config.h"
#include <Common/MapWithMemoryTracking.h>

using namespace DB;

namespace
{
template <typename Container, typename Getter>
size_t countPartitions(const Container & parts, Getter get_partition_id)
{
    if (parts.empty())
        return 0;

    String cur_partition_id = get_partition_id(parts[0]);
    size_t unique_partitions = 1;
    for (size_t i = 1; i < parts.size(); ++i)
    {
        if (get_partition_id(parts[i]) != cur_partition_id)
        {
            ++unique_partitions;
            cur_partition_id = get_partition_id(parts[i]);
        }
    }
    return unique_partitions;
}

size_t countPartitions(const RangesInDataParts & parts_with_ranges)
{
    auto get_partition_id = [](const RangesInDataPart & rng) { return rng.data_part->info.getPartitionId(); };
    return countPartitions(parts_with_ranges, get_partition_id);
}

/// Floats are excluded: -0.0 and 0.0 merge as one key, but a condition can tell them apart
NameSet sortingKeyNamesSafeBeforeFinal(const KeyDescription & sorting_key)
{
    NameSet names;
    for (size_t i = 0; i < sorting_key.column_names.size(); ++i)
    {
        bool has_float = anyInTypeTree(*sorting_key.data_types[i], [](const IDataType & node) { return isFloat(node); });
        if (!has_float)
            names.insert(sorting_key.column_names[i]);
    }
    return names;
}

/// check if a DAG node only depends on sorting key columns
/// (ActionsDAG version of isDeterministicExpressionOverSortingKey, minus determinism - see isNodeDeterministic)
bool isNodeOverSortingKey(const ActionsDAG::Node * node, const NameSet & sorting_key_set)
{
    /// an alias may be named like a key column while computing something else, e.g. `Time AS Path` in a subquery
    if (node->type == ActionsDAG::ActionType::ALIAS)
        return isNodeOverSortingKey(node->children.front(), sorting_key_set);
    if (sorting_key_set.contains(node->result_name))
        return true;
    /// every NULL is one key for FINAL, but `assumeNotNull` returns the value stored under each one
    if (QueryPlanOptimizations::nodeFunctionReadsUnspecifiedValueUnderNull(*node))
        return false;
    if (node->type == ActionsDAG::ActionType::COLUMN)
        return true; // constants are fine
    if (node->type == ActionsDAG::ActionType::INPUT || node->type == ActionsDAG::ActionType::PLACEHOLDER)
        return false; // already checked result_name
    /// `indexHint` has no children, its argument is a separate DAG that the indexes analyze
    if (node->type == ActionsDAG::ActionType::FUNCTION)
        if (const auto * index_hint = FunctionIndexHint::tryGet(node->function_base))
            for (const auto * output : index_hint->getActions().getOutputs())
                if (!isNodeOverSortingKey(output, sorting_key_set))
                    return false;
    for (const auto * child : node->children)
        if (!isNodeOverSortingKey(child, sorting_key_set))
            return false;
    return true;
}

/// Adds to `names` the inputs that the text search functions of the predicate read. Such a function takes the tokenizer
/// and the preprocessor of a text index over the expression it reads only if the names match (see `TextIndexDAGReplacer`),
/// so its result depends on the name.
void addInputsOfTextSearchFunctions(const ActionsDAG::Node & predicate, NameSet & names)
{
    auto is_text_search_function = [](const ActionsDAG::Node & node)
    {
        if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base)
            return false;
        const auto & name = node.function_base->getName();
        return MergeTreeIndexConditionText::needApplyTokenizer(name) || MergeTreeIndexConditionText::needApplyPreprocessor(name)
            || MergeTreeIndexConditionText::needApplyPostprocessor(name);
    };

    std::array<UnorderedSetWithMemoryTracking<const ActionsDAG::Node *>, 2> visited;
    StackWithMemoryTracking<std::pair<const ActionsDAG::Node *, bool>> stack;
    stack.emplace(&predicate, false);
    while (!stack.empty())
    {
        auto [node, in_text_search_function] = stack.top();
        stack.pop();
        if (!visited[in_text_search_function].insert(node).second)
            continue;

        if (in_text_search_function && node->type == ActionsDAG::ActionType::INPUT)
            names.insert(node->result_name);

        const bool in_text_search_function_below = in_text_search_function || is_text_search_function(*node);
        for (const auto * child : node->children)
            stack.emplace(child, in_text_search_function_below);
    }
}

/// The indexes match the filter by column name, so a `JSON` subcolumn read with a redundant type hint, e.g.
/// ``j.a.:`UInt32` `` for `j JSON(a UInt32)`, is renamed in the filter to its name without the hints (see
/// `DataTypeObject::removeRedundantTypeHints`). The name is kept if a key or an index reads the subcolumn by it, if
/// the name without the hints is another column, such as `j.a` beside `j`, or if a text search function reads it.
std::optional<ActionsDAG> buildIndexFilterWithoutRedundantTypeHints(const ActionsDAG & filter, const StorageInMemoryMetadata & metadata)
{
    const auto & columns = metadata.getColumns();
    const auto & predicate = *filter.getOutputs().front();
    UnorderedMapWithMemoryTracking<std::string, ColumnWithTypeAndName> renamed_inputs;
    std::optional<NameSet> kept_names;
    for (const auto * input : filter.getInputs())
    {
        if (!input->result_name.contains(".:`") || renamed_inputs.contains(input->result_name))
            continue;

        auto subcolumn = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, input->result_name);
        if (!subcolumn || !subcolumn->isSubcolumn())
            continue;

        auto subcolumn_name = DataTypeObject::removeRedundantTypeHints(*subcolumn->getTypeInStorage(), subcolumn->getSubcolumnName());
        if (subcolumn_name == subcolumn->getSubcolumnName())
            continue;

        auto name = subcolumn->getNameInStorage() + "." + subcolumn_name;
        auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name);
        if (!column || column->getNameInStorage() != subcolumn->getNameInStorage())
            continue;

        if (!kept_names)
        {
            kept_names.emplace();
            auto add = [&](const Names & names) { kept_names->insert(names.begin(), names.end()); };
            add(metadata.getColumnsRequiredForPartitionKey());
            add(metadata.getColumnsRequiredForSortingKey());
            add(metadata.getColumnsRequiredForPrimaryKey());
            for (const auto & index : metadata.getSecondaryIndices())
                add(index.expression->getRequiredColumns());
            addInputsOfTextSearchFunctions(predicate, *kept_names);
        }

        if (!kept_names->contains(input->result_name))
            renamed_inputs.emplace(input->result_name, ColumnWithTypeAndName{input->result_type, name});
    }

    if (renamed_inputs.empty())
        return {};

    return ActionsDAG::buildFilterActionsDAG({&predicate}, renamed_inputs);
}

/// `Graphite` FINAL rolls rows with different times into one row, so the indexes may prune only by the path,
/// and only when the path leads the sorting key: a rollup group is a run of adjacent rows of one path
std::optional<ActionsDAG> buildGraphiteFinalIndexFilter(const ActionsDAG & filter, const String & path, const StorageInMemoryMetadata & metadata)
{
    /// virtual columns select parts and rows as for the other engines
    NameSet safe_columns;
    for (const auto & column : metadata.virtuals)
        safe_columns.insert(column.name);

    const auto & sorting_key_columns = metadata.getSortingKeyColumns();
    if (!sorting_key_columns.empty() && sorting_key_columns.front() == path)
        safe_columns.insert(path);

    ActionsDAG::NodeRawConstPtrs atoms;
    for (const auto * atom : ActionsDAG::extractConjunctionAtoms(filter.getOutputs().front()))
    {
        if (isNodeOverSortingKey(atom, safe_columns))
            atoms.push_back(atom);
    }
    return ActionsDAG::buildFilterActionsDAG(atoms);
}

bool isNodeDeterministic(const ActionsDAG::Node * node)
{
    /// A constant has one value for the whole query, even one folded from `currentUser` or `now`, so it cannot split
    /// a dedup group. Only a lambda folded into a constant runs per row, so its body is checked.
    if (!allNodeFunctions(*node, [](const IFunctionBase & function) { return function.isDeterministic(); }))
        return false;

    if (node->type == ActionsDAG::ActionType::COLUMN && node->column && isSetMutableDuringQuery(*node->column))
        return false;

    for (const auto * child : node->children)
        if (!isNodeDeterministic(child))
            return false;
    return true;
}

using VirtualColumnUtils::isDeterministicAllowingTopKFilter;

bool restoreDAGInputs(ActionsDAG & dag, const NameSet & inputs)
{
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> outputs(dag.getOutputs().begin(), dag.getOutputs().end());
    bool added = false;
    for (const auto * input : dag.getInputs())
    {
        if (inputs.contains(input->result_name) && !outputs.contains(input))
        {
            dag.getOutputs().push_back(input);
            added = true;
        }
    }

    return added;
}

/// Same as above, but for a filter DAG whose result column is erased by name after the DAG runs.
/// A requested column that is already an output is still erased when it happens to BE that filter
/// column (a bare `PREWHERE c`, or a row policy `USING b`), so there the remove-filter flag is
/// cleared instead: after filtering the column keeps its original values for the surviving rows.
/// Only the filter column itself is exempted, so a computed filter column keeps being removed.
/// Same reasoning and shape as `reexpose_in_filter` in `addStartingPartOffsetAndPartOffset`.
bool restoreFilterDAGInputs(ActionsDAG & dag, const String & filter_column_name, bool & remove_filter_column, const NameSet & inputs)
{
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> outputs(dag.getOutputs().begin(), dag.getOutputs().end());
    bool added = false;
    for (const auto * input : dag.getInputs())
    {
        if (!inputs.contains(input->result_name))
            continue;

        if (!outputs.contains(input))
        {
            dag.getOutputs().push_back(input);
            added = true;
        }
        else if (remove_filter_column && input->result_name == filter_column_name)
        {
            remove_filter_column = false;
            added = true;
        }
    }

    return added;
}

bool restorePrewhereInputs(FilterDAGInfo * row_level_filter, PrewhereInfo * info, const NameSet & inputs)
{
    bool added = false;
    /// Both DAGs must be visited: `||` would short-circuit and skip the prewhere restore.
    if (row_level_filter)
        added |= restoreFilterDAGInputs(
            row_level_filter->actions, row_level_filter->column_name, row_level_filter->do_remove_column, inputs);

    if (info)
        added |= restoreFilterDAGInputs(
            info->prewhere_actions, info->prewhere_column_name, info->remove_prewhere_column, inputs);

    return added;
}

}

namespace CurrentMetrics
{
    extern const Metric TemporaryFilesForSort;
}

namespace ProfileEvents
{
    extern const Event ExternalSortCompressedBytes;
    extern const Event ExternalSortUncompressedBytes;
    extern const Event ExternalSortWritePart;
    extern const Event RuntimeFilterIndexAnalysisReads;
    extern const Event IndexAnalysisRounds;
    extern const Event SelectedParts;
    extern const Event SelectedPartsTotal;
    extern const Event GranulesDroppedByPartitionKey;
    extern const Event SelectedRanges;
    extern const Event SelectedMarks;
    extern const Event SelectedMarksTotal;
    extern const Event SelectQueriesWithPrimaryKeyUsage;
    extern const Event DistributedPlanWorkerPartsReceived;
    extern const Event DistributedPlanWorkerPartsScanned;
    extern const Event DistributedPlanWorkerPartsPruned;
}

namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_asynchronous_read_from_io_pool_for_merge_tree;
    extern const SettingsBool parallel_replicas_plan_based;
    extern const SettingsUInt64 max_rows_to_transfer;
    extern const SettingsUInt64 max_bytes_to_transfer;
    extern const SettingsBool allow_calculating_subcolumns_sizes_for_merge_tree_reading;
    extern const SettingsBool allow_prefetched_read_pool_for_local_filesystem;
    extern const SettingsBool allow_prefetched_read_pool_for_remote_filesystem;
    extern const SettingsBool compile_sort_description;
    extern const SettingsBool distributed_plan_prefer_replicas_over_workers;
    extern const SettingsBool do_not_merge_across_partitions_select_final;
    extern const SettingsBool enable_automatic_decision_for_merging_across_partitions_for_final;
    extern const SettingsBool enable_vertical_final;
    extern const SettingsBool force_aggregate_partitions_independently;
    extern const SettingsBool force_creating_set_partitions_independently;
    extern const SettingsBool force_distinct_partitions_independently;
    extern const SettingsBool force_window_partitions_independently;
    extern const SettingsBool force_optimize_projection;
    extern const SettingsString force_optimize_projection_name;
    extern const SettingsString ignore_data_skipping_indexes;
    extern const SettingsBool prefer_optimize_projection;
    extern const SettingsUInt64 max_number_of_partitions_for_independent_aggregation;
    extern const SettingsUInt64 max_number_of_partitions_for_independent_distinct;
    extern const SettingsUInt64 max_number_of_partitions_for_independent_window;
    extern const SettingsInt64 max_partitions_to_read;
    extern const SettingsUInt64 min_marks_per_part_to_load_statistics;
    extern const SettingsUInt64 max_rows_to_read;
    extern const SettingsUInt64 max_rows_to_read_leaf;
    extern const SettingsMaxThreads max_final_threads;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsUInt64 max_streams_for_merge_tree_reading;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsUInt64 max_threads_for_indexes;
    extern const SettingsUInt64 merge_tree_max_bytes_to_use_cache;
    extern const SettingsUInt64 merge_tree_max_rows_to_use_cache;
    extern const SettingsUInt64 merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem;
    extern const SettingsUInt64 merge_tree_min_rows_for_concurrent_read_for_remote_filesystem;
    extern const SettingsUInt64 merge_tree_min_bytes_for_concurrent_read;
    extern const SettingsUInt64 merge_tree_min_bytes_per_read_stream;
    extern const SettingsUInt64 merge_tree_min_rows_for_concurrent_read;
    extern const SettingsFloat merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability;
    extern const SettingsBool merge_tree_use_const_size_tasks_for_remote_reading;
    extern const SettingsUInt64 min_count_to_compile_sort_description;
    extern const SettingsBool optimize_constant_columns_after_filter;
    extern const SettingsBool optimize_read_in_reverse_order_final;
    extern const SettingsOverflowMode read_overflow_mode;
    extern const SettingsOverflowMode read_overflow_mode_leaf;
    extern const SettingsUInt64 parallel_replicas_count;
    extern const SettingsBool parallel_replicas_index_analysis_only_on_coordinator;
    extern const SettingsBool parallel_replicas_support_projection;
    extern const SettingsBool distributed_index_analysis;
    extern const SettingsBool distributed_index_analysis_for_non_shared_merge_tree;
    extern const SettingsUInt64 preferred_block_size_bytes;
    extern const SettingsUInt64 preferred_max_column_in_block_size_bytes;
    extern const SettingsUInt64 read_in_order_two_level_merge_threshold;
    extern const SettingsBool split_parts_ranges_into_intersecting_and_non_intersecting_final;
    extern const SettingsBool split_intersecting_parts_ranges_into_layers_final;
    extern const SettingsBool use_constant_folding_in_index_analysis;
    extern const SettingsBool use_primary_key;
    extern const SettingsBool use_partition_pruning;
    extern const SettingsBool use_statistics;
    extern const SettingsBool use_skip_indexes;
    extern const SettingsBool use_skip_indexes_if_final;
    extern const SettingsBool use_skip_indexes_for_disjunctions;
    extern const SettingsBool use_uncompressed_cache;
    extern const SettingsBool use_columns_cache;
    extern const SettingsNonZeroUInt64 merge_tree_min_read_task_size;
    extern const SettingsUInt64 merge_tree_read_end_tasks_per_stream;
    extern const SettingsBool read_in_order_use_virtual_row;
    extern const SettingsBool read_in_order_use_virtual_row_per_block;
    extern const SettingsBool use_skip_indexes_if_final_exact_mode;
    extern const SettingsBool use_skip_indexes_on_data_read;
    extern const SettingsBool parallel_replicas_evaluate_skip_indexes_per_task;
    extern const SettingsBool use_index_for_in_with_subqueries;
    extern const SettingsBool enable_join_runtime_filters_index_analysis;
    extern const SettingsBool use_indexes_refiner_in_read_pools;
    extern const SettingsUInt64 join_runtime_filter_exact_values_limit;
    extern const SettingsBool use_skip_indexes_for_top_k;
    extern const SettingsBool use_top_k_dynamic_filtering;
    extern const SettingsBool use_query_condition_cache;
    extern const SettingsBool use_query_condition_cache_for_top_k;
    extern const SettingsBool use_query_condition_cache_for_time_conditions;
    extern const SettingsFloat query_condition_cache_time_condition_grid_factor;
    extern const SettingsUInt64 predicate_statistics_sample_rate;
    extern const SettingsNonZeroUInt64 max_parallel_replicas;
    extern const SettingsUInt64 parallel_replicas_batches_per_replica;
    extern const SettingsUInt64 parallel_replicas_min_bytes_per_task;
    extern const SettingsUInt64 query_plan_max_step_description_length;
    extern const SettingsBool apply_row_policy_after_final;
    extern const SettingsBool apply_prewhere_after_final;
    extern const SettingsBool defer_partition_pruning_after_final;
    extern const SettingsBool distributed_index_analysis_only_on_coordinator;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 index_granularity;
    extern const MergeTreeSettingsUInt64 index_granularity_bytes;
    extern const MergeTreeSettingsUInt64 max_concurrent_queries;
    extern const MergeTreeSettingsInt64 max_partitions_to_read;
    extern const MergeTreeSettingsUInt64 min_marks_to_honor_max_concurrent_queries;
    extern const MergeTreeSettingsBool share_nested_offsets;
    extern const MergeTreeSettingsUInt64 distributed_index_analysis_min_parts_to_activate;
    extern const MergeTreeSettingsUInt64 distributed_index_analysis_min_indexes_bytes_to_activate;
}

namespace FailPoints
{
    extern const char distributed_plan_read_in_order_with_another_sorting_key[];
}

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int INCOMPATIBLE_COLUMNS;
    extern const int INCORRECT_DATA;
    extern const int INDEX_NOT_USED;
    extern const int LOGICAL_ERROR;
    extern const int METADATA_MISMATCH;
    extern const int NOT_IMPLEMENTED;
    extern const int TOO_MANY_PARTITIONS;
    extern const int NO_SUCH_DATA_PART;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNKNOWN_TABLE;
}

/// Version of the `ReadFromMergeTree` step which carries `SelectQueryInfo::parallel_replicas_read_suffix`.
static constexpr UInt64 STEP_VERSION_WITH_READ_SUFFIX = 2;
/// Version of the `ReadFromMergeTree` step which carries the sorting key of a distributed read in order or with `FINAL`.
static constexpr UInt64 STEP_VERSION_WITH_SORTING_KEY = 3;

namespace FailPoints
{
    /// Simulates a replica whose local parts snapshot became empty (parts merged away or dropped)
    /// between the coordinator planning a distributed read and this replica deserializing it.
    extern const char distributed_plan_read_empty_snapshot_on_deserialize[];
}

static bool checkAllPartsOnRemoteFS(const RangesInDataParts & parts)
{
    for (const auto & part : parts)
    {
        if (!part.data_part->isStoredOnRemoteDisk())
            return false;
    }
    return true;
}

static bool checkAnyPartOnRemoteFS(const RangesInDataParts & parts)
{
    for (const auto & part : parts)
    {
        if (part.data_part->isStoredOnRemoteDisk())
            return true;
    }
    return false;
}

/// build sort description for output stream
static SortDescription getSortDescriptionForOutputHeader(
    const SharedHeader & output_header,
    const Names & sorting_key_columns,
    const std::vector<bool> & reverse_flags, // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `KeyDescription::reverse_flags` is std::vector
    const int sort_direction,
    InputOrderInfoPtr input_order_info,
    const FilterDAGInfoPtr & row_level_filter,
    const PrewhereInfoPtr & prewhere_info,
    bool enable_vertical_final)
{
    /// Updating sort description can be done after PREWHERE actions are applied to the header.
    /// After PREWHERE actions are applied, column names in header can differ from storage column names due to aliases
    /// To mitigate it, we're trying to build original header and use it to deduce sorting description
    /// TODO: this approach is fragile, it'd be more robust to update sorting description for the whole plan during plan optimization
    Block original_header = output_header->cloneEmpty();
    if (prewhere_info)
    {
        {
            FindOriginalNodeForOutputName original_column_finder(prewhere_info->prewhere_actions);
            for (auto & column : original_header)
            {
                const auto * original_node = original_column_finder.find(column.name);
                if (original_node)
                    column.name = original_node->result_name;
            }
        }
    }

    if (row_level_filter)
    {
        FindOriginalNodeForOutputName original_column_finder(row_level_filter->actions);
        for (auto & column : original_header)
        {
            const auto * original_node = original_column_finder.find(column.name);
            if (original_node)
                column.name = original_node->result_name;
        }
    }

    SortDescription sort_description;
    const Block & header = *output_header;
    size_t sort_columns_size = sorting_key_columns.size();
    sort_description.reserve(sort_columns_size);
    for (size_t i = 0; i < sort_columns_size; ++i)
    {
        const auto & sorting_key = sorting_key_columns[i];
        const auto it = std::find_if(
            original_header.begin(), original_header.end(), [&sorting_key](const auto & column) { return column.name == sorting_key; });
        if (it == original_header.end())
            break;

        const size_t column_pos = std::distance(original_header.begin(), it);
        if (!reverse_flags.empty() && reverse_flags[i])
            sort_description.emplace_back((header.begin() + column_pos)->name, sort_direction * -1);
        else
            sort_description.emplace_back((header.begin() + column_pos)->name, sort_direction);
    }

    if (input_order_info && !enable_vertical_final)
    {
        const size_t used_prefix_of_sorting_key_size = input_order_info->used_prefix_of_sorting_key_size;
        if (sort_description.size() > used_prefix_of_sorting_key_size)
            sort_description.resize(used_prefix_of_sorting_key_size);

        return sort_description;
    }

    return {};
}

static Int64 getMaxPartitionsToRead(const Settings & settings, const MergeTreeSettings & data_settings)
{
    return settings[Setting::max_partitions_to_read].changed
        ? settings[Setting::max_partitions_to_read].value
        : data_settings[MergeTreeSetting::max_partitions_to_read].value;
}

std::shared_ptr<QueryIdHolder> ReadFromMergeTree::AnalysisResult::checkLimits(
    const Context & context_, const MergeTreeData & data_, const MergeTreeSettings & data_settings_) const
{
    const Settings & settings = context_.getSettingsRef();
    auto max_partitions_to_read = getMaxPartitionsToRead(settings, data_settings_);
    /// Without its own analysis a follower would count parts that the coordinator never assigns to it.
    /// The initiator checks the limit on the coordinator's analysis.
    if (max_partitions_to_read > 0 && !index_analysis_was_already_done_on_initiator)
    {
        SetWithMemoryTracking<String> partitions;
        for (const auto & part_with_ranges : parts_with_ranges)
            partitions.insert(part_with_ranges.data_part->info.getPartitionId());
        if (partitions.size() > static_cast<size_t>(max_partitions_to_read))
        {
            throw Exception(
                ErrorCodes::TOO_MANY_PARTITIONS,
                "Too many partitions to read. Current {}, max {}",
                partitions.size(),
                max_partitions_to_read);
        }
    }

    return admitToConcurrentQueries(context_, data_, data_settings_, selected_marks);
}

std::shared_ptr<QueryIdHolder> ReadFromMergeTree::admitToConcurrentQueries(
    const Context & context_, const MergeTreeData & data_, const MergeTreeSettings & data_settings_, UInt64 marks)
{
    if (data_settings_[MergeTreeSetting::max_concurrent_queries] > 0
        && data_settings_[MergeTreeSetting::min_marks_to_honor_max_concurrent_queries] > 0
        && marks >= data_settings_[MergeTreeSetting::min_marks_to_honor_max_concurrent_queries])
    {
        /// The limit counts whole queries: `initial_query_id` is shared by every fragment and secondary
        /// query of one client query, and is empty only when the client itself sent a secondary query.
        auto query_id = context_.getInitialQueryId();
        if (query_id.empty())
            query_id = context_.getCurrentQueryId();
        if (!query_id.empty())
            return data_.getQueryIdHolder(query_id, data_settings_[MergeTreeSetting::max_concurrent_queries]);
    }

    return nullptr;
}

ReadFromMergeTree::ReadFromMergeTree(
    RangesInDataPartsPtr parts_,
    MergeTreeData::MutationsSnapshotPtr mutations_,
    Names all_column_names_,
    const MergeTreeData & data_,
    MergeTreeSettingsPtr data_settings_,
    const SelectQueryInfo & query_info_,
    const StorageSnapshotPtr & storage_snapshot_,
    const ContextPtr & context_,
    size_t max_block_size_,
    size_t num_streams_,
    PartitionIdToMaxBlockPtr max_block_numbers_to_read_,
    LoggerPtr log_,
    AnalysisResultPtr analyzed_result_ptr_,
    bool enable_parallel_reading_,
    std::optional<MergeTreeAllRangesCallback> all_ranges_callback_,
    std::optional<MergeTreeReadTaskCallback> read_task_callback_,
    std::optional<size_t> number_of_current_replica_)
    : SourceStepWithFilter(std::make_shared<const Block>(MergeTreeSelectProcessor::transformHeader(
        storage_snapshot_->getSampleBlockForColumns(all_column_names_),
        query_info_.row_level_filter,
        query_info_.prewhere_info)), all_column_names_, query_info_, storage_snapshot_, context_)
    , data_settings(std::move(data_settings_))
    , reader_settings(MergeTreeReaderSettings::createForQuery(context_, *data_settings, query_info_))
    , prepared_parts(std::move(parts_))
    , mutations_snapshot(std::move(mutations_))
    , all_column_names(std::move(all_column_names_))
    , data(data_)
    , actions_settings(ExpressionActionsSettings(context_))
    , block_size{
        .max_block_size_rows = max_block_size_,
        .preferred_block_size_bytes = context->getSettingsRef()[Setting::preferred_block_size_bytes],
        .preferred_max_column_in_block_size_bytes = context->getSettingsRef()[Setting::preferred_max_column_in_block_size_bytes]}
    , requested_num_streams(num_streams_)
    , max_block_numbers_to_read(std::move(max_block_numbers_to_read_))
    , log(std::move(log_))
    , analyzed_result_ptr(analyzed_result_ptr_)
    , is_parallel_reading_from_replicas(enable_parallel_reading_)
    , number_of_current_replica(number_of_current_replica_)
{
    reads_projection_parts = (prepared_parts && !prepared_parts->empty() && prepared_parts->front().data_part->isProjectionPart())
        || (analyzed_result_ptr && analyzed_result_ptr->readFromProjection());

    if (is_parallel_reading_from_replicas)
    {
        /// Taken exactly as given: a read marked by `enableParallelReadingFromReplicasForSerialization`
        /// is coordinated but carries no callbacks, because it is executed on the replicas, not here.
        all_ranges_callback = std::move(all_ranges_callback_);
        read_task_callback = std::move(read_task_callback_);
    }

    const auto & settings = context->getSettingsRef();
    /// The `max_streams_for_merge_tree_reading` setting is bounded by `doSettingsSanityCheckClamp`.
    if (const UInt64 max_streams_for_merge_tree_reading = settings[Setting::max_streams_for_merge_tree_reading])
    {
        if (settings[Setting::allow_asynchronous_read_from_io_pool_for_merge_tree])
        {
            /// When async reading is enabled, allow to read using more streams.
            /// Will add resize to output_streams_limit to reduce memory usage.
            output_streams_limit = std::min<size_t>(requested_num_streams, max_streams_for_merge_tree_reading);
            /// We intentionally set `max_streams` to 1 in InterpreterSelectQuery in case of small limit.
            /// Changing it here to `max_streams_for_merge_tree_reading` proven itself as a threat for performance.
            if (requested_num_streams != 1)
                requested_num_streams = std::max<size_t>(requested_num_streams, max_streams_for_merge_tree_reading);
        }
        else
            /// Just limit requested_num_streams otherwise.
            requested_num_streams = std::min<size_t>(requested_num_streams, max_streams_for_merge_tree_reading);
    }
    /// `requested_num_streams` drives pipes.reserve()/resize() downstream, which throws
    /// std::length_error when unbounded. It can be amplified past any setting clamp via
    /// `max_streams_to_max_threads_ratio`, so bound the effective value here too.
    requested_num_streams = std::min<size_t>(requested_num_streams, 256 * getNumberOfCPUCoresToUse());

    /// Add explicit description.
    std::string description = data.getStorageID().getFullNameNotQuoted();
    setStepDescription(description, context->getSettingsRef()[Setting::query_plan_max_step_description_length]);
    enable_vertical_final = query_info.isFinal() && context->getSettingsRef()[Setting::enable_vertical_final]
        && data.merging_params.mode == MergeTreeData::MergingParams::Replacing;
}

std::unique_ptr<ReadFromMergeTree> ReadFromMergeTree::createLocalParallelReplicasReadingStep(
    ContextPtr & context_,
    AnalysisResultPtr analyzed_result_ptr_,
    MergeTreeAllRangesCallback all_ranges_callback_,
    MergeTreeReadTaskCallback read_task_callback_,
    size_t replica_number)
{
    const bool enable_parallel_reading = true;
    auto parallel_replicas_step = std::make_unique<ReadFromMergeTree>(
        /// Optimized version of getParts() to avoid extra copy
        analyzed_result_ptr ? std::make_shared<RangesInDataParts>(analyzed_result_ptr->parts_with_ranges) : prepared_parts,
        mutations_snapshot,
        all_column_names,
        data,
        data_settings,
        getQueryInfo(),
        getStorageSnapshot(),
        context_,
        block_size.max_block_size_rows,
        requested_num_streams,
        max_block_numbers_to_read,
        log,
        std::move(analyzed_result_ptr_),
        enable_parallel_reading,
        all_ranges_callback_,
        read_task_callback_,
        replica_number);

    /// `virtual_row_conversion`, `output_each_partition_through_separate_port`
    /// and `index_read_tasks` are plan-local state that lives outside `SelectQueryInfo`, so the
    /// constructor does not carry them — propagate them explicitly, like `clone` does.
    /// `virtual_row_conversion` matters because
    /// `optimizeReadInOrder` keeps the read-in-order-through-join plan only when the virtual-row
    /// markers are available (see the `joins_to_keep_in_order` check there); executing a rebuilt
    /// read without them would make the sort after the join unable to tell which stream to pull.
    /// `output_each_partition_through_separate_port` matters because the downstream `LimitByStep`
    /// / `AggregatingStep` in the cloned fragment already committed to skipping the stream merge;
    /// a rebuilt read that forgets the flag could split one partition across several streams and
    /// silently emit duplicate `LIMIT BY` groups or partially aggregated results.
    /// `index_read_tasks` matters because `processAndOptimizeTextIndexFunctions` rewrites the filter to
    /// synthetic `__text_index_*` columns and only these tasks tell `MergeTreeSelectProcessor` how to
    /// materialize them, so a rebuilt read without them keeps the rewritten filter but cannot produce
    /// its inputs (`optimizeLazyFinal` copies them for the same reason).
    parallel_replicas_step->query_task_size_limit = query_task_size_limit;
    parallel_replicas_step->enable_vertical_final = enable_vertical_final;
    parallel_replicas_step->virtual_row_conversion = virtual_row_conversion;
    parallel_replicas_step->output_each_partition_through_separate_port = output_each_partition_through_separate_port;
    parallel_replicas_step->index_read_tasks = index_read_tasks;

    /// This replaces the read step in place, so it must carry over the same state as `clone`: a step
    /// that was already stamped by `tryOptimizeTopK` would otherwise look like a plain read here and
    /// consult or populate the query condition cache under the unsalted condition hash. As in `clone`,
    /// copy `top_k_filter_info` by value - the part-set salt is already folded into its `condition_hash`
    /// by `setTopKColumn` - and copy `allow_query_condition_cache`, which is what actually gates both
    /// index analysis and the reader.
    parallel_replicas_step->allow_query_condition_cache = allow_query_condition_cache;
    parallel_replicas_step->allow_top_k_prewhere_query_condition_cache = allow_top_k_prewhere_query_condition_cache;
    parallel_replicas_step->top_k_filter_info = top_k_filter_info;
    /// (`index_read_tasks` is copied above for the same reason: `createLocalPlanForParallelReplicas`
    /// runs the full plan optimization, so the replaced step can already have a predicate rewritten
    /// to `__text_index_*` virtual columns that only this task map materializes.)
    /// Empty for a classic parallel-replicas local plan, which is still unoptimized here and gets its
    /// descriptors from its own optimization; carries them for a plan-based fragment, which does not.
    parallel_replicas_step->copyJoinRuntimeFilterIndexAnalysisDescriptors(*this);
    return parallel_replicas_step;
}

/// Returns nullptr when no index is applied at data-read time or the feature is disabled.
static MergeTreeReadRangesRefinerPtr createIndexReadRangesRefiner(
    const MergeTreeIndexBuildContextPtr & index_build_context,
    const StorageMetadataPtr & metadata_snapshot,
    const Settings & settings)
{
    if (!index_build_context)
        return nullptr;

    if (!settings[Setting::use_indexes_refiner_in_read_pools])
        return nullptr;

    /// Refining at task-cut time could snapshot JOIN runtime filters before they are published and narrow the tasks by
    /// that result. Keep the build at reader initialization instead, where a result built before the filters are ready
    /// is built again once they are (see `MergeTreeSkipIndexReader::setRuntimeFiltersReadyCheck`).
    if (index_build_context->index_reader_pool->hasRuntimeFilters())
        return nullptr;

    return std::make_shared<IndexReadRangesRefiner>(index_build_context, metadata_snapshot);
}

/// Looks through aliases. Functions must be the same object: one with the same name may have captured other settings.
static bool isSameCondition(const ActionsDAG::Node * lhs, const ActionsDAG::Node * rhs)
{
    while (lhs->type == ActionsDAG::ActionType::ALIAS)
        lhs = lhs->children.front();
    while (rhs->type == ActionsDAG::ActionType::ALIAS)
        rhs = rhs->children.front();

    if (lhs->type != rhs->type || !lhs->result_type->equals(*rhs->result_type))
        return false;

    switch (lhs->type)
    {
        case ActionsDAG::ActionType::INPUT:
            return lhs->result_name == rhs->result_name;
        case ActionsDAG::ActionType::COLUMN:
            return lhs->getHash() == rhs->getHash();
        case ActionsDAG::ActionType::FUNCTION:
            if (!lhs->function_base || lhs->function_base != rhs->function_base || lhs->children.size() != rhs->children.size())
                return false;
            for (size_t i = 0; i < lhs->children.size(); ++i)
                if (!isSameCondition(lhs->children[i], rhs->children[i]))
                    return false;
            return true;
        default:
            return false;
    }
}

/// The WHERE key, valid if every PREWHERE conjunct but the join runtime filters is a WHERE conjunct: WHERE implies them.
static std::optional<std::pair<UInt64, String>> getQueryConditionCacheKeyForRuntimeFilteredPrewhere(
    const ReadFromMergeTree & read_step, UInt64 settings_salt)
{
    const auto & query_info = read_step.getQueryInfo();
    const auto & filter_actions_dag = query_info.filter_actions_dag;
    if (!query_info.prewhere_info || !filter_actions_dag || query_info.isFinal() || filter_actions_dag->getOutputs().size() != 1
        || !VirtualColumnUtils::isDeterministic(filter_actions_dag->getOutputs().front()))
        return {};

    const auto & prewhere_info = *query_info.prewhere_info;
    const auto * prewhere_node = prewhere_info.prewhere_actions.tryFindInOutputs(prewhere_info.prewhere_column_name);
    if (!prewhere_node || VirtualColumnUtils::isDeterministic(prewhere_node))
        return {};

    const auto where_conjuncts = ActionsDAG::extractConjunctionAtoms(filter_actions_dag->getOutputs().front());

    bool has_runtime_filter = false;
    bool has_query_conjunct = false;
    for (const auto * atom : ActionsDAG::extractConjunctionAtoms(prewhere_node))
    {
        if (isDynamicRuntimePrewhereFilter(atom))
        {
            has_runtime_filter = true;
            continue;
        }
        if (!VirtualColumnUtils::isDeterministic(atom)
            || !std::ranges::any_of(where_conjuncts, [&](const auto * where_atom) { return isSameCondition(atom, where_atom); }))
            return {};
        has_query_conjunct = true;
    }

    if (!has_runtime_filter || !has_query_conjunct)
        return {};

    return std::make_pair(
        queryConditionCacheHash(filter_actions_dag->getOutputs().front()->getHash(), settings_salt), filter_actions_dag->getNames()[0]);
}

/// A parallel replicas read pool reads what the coordinator assigns: let this replica's query condition cache narrow it.
static MergeTreeReadRangesRefinerPtr addQueryConditionCacheReadRangesRefiner(
    const QueryConditionCacheReadRangesPtr & query_condition_cache_read_ranges, MergeTreeReadRangesRefinerPtr refiner)
{
    if (!query_condition_cache_read_ranges)
        return refiner;

    return std::make_shared<QueryConditionCacheReadRangesRefiner>(query_condition_cache_read_ranges, std::move(refiner));
}

/// A replica that skipped its own index analysis would evaluate skip indexes at read time over whole parts. Narrow them
/// to the ranges analyzed on the initiator: the coordinator assigns only marks within them. A part missing from the
/// analyzed set is never assigned to this replica.
static void setAnalyzedSkipIndexReadRanges(
    MergeTreeIndexBuildContext & index_build_context,
    const RangesInDataParts & parts_with_ranges,
    const RangesInDataPartsDescription & analyzed_parts)
{
    MapWithMemoryTracking<std::pair<MergeTreePartInfo, String>, const MarkRanges *> analyzed_ranges;
    for (const auto & part : analyzed_parts)
        analyzed_ranges.emplace(std::pair{part.info, part.projection_name}, &part.ranges);

    for (const auto & part : parts_with_ranges)
    {
        const bool is_projection = part.data_part->isProjectionPart();
        const auto & info = is_projection ? part.parent_part->info : part.data_part->info;
        const String & projection_name = is_projection ? part.data_part->name : "";
        if (auto it = analyzed_ranges.find({info, projection_name}); it != analyzed_ranges.end())
            index_build_context.addAnalyzedReadRanges(part.part_index_in_query, *it->second);
    }
}

/// The upper bound of the task size of a read by parallel replicas.
/// A replica asks the coordinator for one task per thread at once. If that is more than its share, the replica that
/// starts first (e.g. the initiator with a local plan) takes the whole read before the others ask. Bound the batch by
/// a part of the share of a replica (`sum_marks / replicas`): one of as many parts as there are replicas, which leaves
/// something to steal for every other replica, but of no more than `batches_per_replica` parts
/// (`parallel_replicas_batches_per_replica`; zero is no limit). Without that limit the replicas make as many requests
/// to the coordinator as the square of their number, and as many times more reads from an object storage, where every
/// task is a read of its own. A replica may always take the smallest segment, though: a read too small for that is
/// not worth balancing, and smaller tasks would only add requests to the coordinator.
static size_t minMarksPerTaskCapForParallelReplicas(
    size_t sum_marks, size_t threads, size_t replicas, size_t batches_per_replica, size_t min_read_task_size)
{
    const size_t batches = batches_per_replica ? std::min(replicas, batches_per_replica) : replicas;
    const size_t max_marks_per_batch
        = std::max<size_t>(sum_marks / replicas / batches, MergeTreeReadPoolParallelReplicas::mark_segment_size_borders.front());
    return std::max<size_t>(min_read_task_size, max_marks_per_batch / std::max<size_t>(threads, 1));
}

/// Applies the bound to the settings of a pool of such a read, in order or not.
static void boundTaskSizeForParallelReplicas(MergeTreeReadPoolBase::PoolSettings & pool_settings, const Settings & settings)
{
    if (pool_settings.total_query_nodes <= 1)
        return;

    pool_settings.max_min_marks_per_task = minMarksPerTaskCapForParallelReplicas(
        pool_settings.sum_marks,
        pool_settings.threads,
        pool_settings.total_query_nodes,
        settings[Setting::parallel_replicas_batches_per_replica],
        settings[Setting::merge_tree_min_read_task_size]);
    pool_settings.min_marks_for_concurrent_read
        = std::min(pool_settings.min_marks_for_concurrent_read, pool_settings.max_min_marks_per_task);
}

Pipe ReadFromMergeTree::readFromPoolParallelReplicas(
    RangesInDataParts parts_with_range,
    const MergeTreeIndexBuildContextPtr & index_build_context,
    Names required_columns,
    PoolSettings pool_settings)
{
    const auto & client_info = context->getClientInfo();

    auto extension = ParallelReadingExtension{
        all_ranges_callback.value(),
        read_task_callback.value(),
        number_of_current_replica.value_or(client_info.number_of_current_replica),
        getReplicasCountForParallelReading(),
        getParallelReplicasStreamId()};

    /// Set total rows in progress only on initiator with local plan, otherwise rows will be counted multiple times.
    /// The coordinator cannot report them in this case: it receives the initiator's announcement
    /// before the progress callback is set by remote sources.
    size_t total_rows = 0;
    if (isParallelReplicasLocalPlanForInitiator())
    {
        total_rows = parts_with_range.getRowsCountAllParts();
        if (query_info.trivial_limit > 0 && query_info.trivial_limit < total_rows)
            total_rows = query_info.trivial_limit;
    }

    boundTaskSizeForParallelReplicas(pool_settings, context->getSettingsRef());
    /// The tasks of a read in order are not raised: the pool of such a read has one task size for all its parts.
    if (pool_settings.total_query_nodes > 1)
        pool_settings.min_bytes_per_task = context->getSettingsRef()[Setting::parallel_replicas_min_bytes_per_task];

    auto pool = std::make_shared<MergeTreeReadPoolParallelReplicas>(
        extension,
        std::move(parts_with_range),
        mutations_snapshot,
        shared_virtual_fields,
        index_read_tasks,
        storage_snapshot,
        query_info.row_level_filter,
        query_info.prewhere_info,
        actions_settings,
        reader_settings,
        required_columns,
        pool_settings,
        block_size,
        context);

    pool->setReadRangesRefiner(addQueryConditionCacheReadRangesRefiner(
        query_condition_cache_read_ranges,
        createIndexReadRangesRefiner(index_build_context, storage_snapshot->metadata, context->getSettingsRef())));

    setEvaluateSkipIndexesPerTask(index_build_context);

    /// Default mode needs the announcement response only for the analyzed ranges, so it is requested only by a follower
    /// whose read-time skip-index reader would otherwise evaluate over whole parts.
    const bool wants_analyzed_ranges = index_build_context && index_build_context->needs_analyzed_ranges;
    auto response = extension.sendInitialRequest(
        CoordinationMode::Default,
        pool->buildAnnouncementDescriptions(),
        pool->getMarkSegmentSize(),
        pool->getMinMarksPerRequest(),
        wants_analyzed_ranges);

    if (wants_analyzed_ranges && response)
        setAnalyzedSkipIndexReadRanges(*index_build_context, pool->getPartsRanges(), response->parts);

    Pipes pipes;

    for (size_t i = 0; i < pool_settings.threads; ++i)
    {
        auto algorithm = std::make_unique<MergeTreeThreadSelectAlgorithm>(i);

        auto processor = std::make_unique<MergeTreeSelectProcessor>(
            pool,
            std::move(algorithm),
            query_info.row_level_filter,
            query_info.prewhere_info,
            index_read_tasks,
            actions_settings,
            reader_settings,
            index_build_context,
            lazy_materializing_rows);

        auto source = std::make_shared<MergeTreeSource>(std::move(processor), data.getLogName());

        if (i == 0 && total_rows)
            source->addTotalRowsApprox(total_rows);

        pipes.emplace_back(std::move(source));
    }

    return Pipe::unitePipes(std::move(pipes));
}


bool ReadFromMergeTree::setEvaluateSkipIndexesPerTask(const MergeTreeIndexBuildContextPtr & index_build_context) const
{
    const auto & settings = context->getSettingsRef();
    /// The refiner cuts ranges of one mark after a cut it rejects, and an evaluation per cut costs more than the one per
    /// part. A read with `FINAL` reads some parts by the pool, but merges others in order.
    if (!index_build_context || !settings[Setting::parallel_replicas_evaluate_skip_indexes_per_task]
        || settings[Setting::use_indexes_refiner_in_read_pools] || isQueryWithFinal() || output_each_partition_through_separate_port)
        return false;

    const size_t max_granularity = index_build_context->index_reader_pool->getMaxGranularityOfPlainSkipIndexes();
    if (!max_granularity)
        return false;

    index_build_context->evaluate_skip_indexes_per_task = true;
    /// Every task evaluating the indexes over its own ranges needs no ranges of the whole part.
    if (max_granularity == 1)
    {
        index_build_context->needs_analyzed_ranges = false;
        LOG_DEBUG(log, "Skip indexes are evaluated per read task");
        return true;
    }

    /// A granule of an index of `GRANULARITY 1` is one mark, read by one task whatever its size. A coarser granule spans
    /// marks of several tasks, each of which reads it, so the tasks evaluate the indexes themselves only if they read
    /// several such granules: at least 4 of the coarsest index. Only the granules at the edges of a range can be shared
    /// with other tasks, so a task evaluates at most 2 / 4 = 50% more than its marks need, in its own thread, while a
    /// build per part evaluates the whole part on every replica that reads some of it. The size of the tasks is not
    /// known here (under parallel replicas the coordinator chooses it), so the first task of a part decides for the
    /// part (see `PartEvaluatedPerTask`).
    size_t min_marks_to_evaluate = 0;
    /// A granularity near the maximum of `size_t` saturates: no task is that large, so every task takes the result of
    /// its part.
    if (common::mulOverflow(max_granularity, size_t{4}, min_marks_to_evaluate))
        min_marks_to_evaluate = std::numeric_limits<size_t>::max();
    index_build_context->min_marks_to_evaluate_skip_indexes_per_task = min_marks_to_evaluate;
    /// The splits of a read in order share the context.
    if (index_build_context->parts_evaluated_per_task.empty())
        for (const auto & [part_index, _] : index_build_context->read_ranges)
            index_build_context->parts_evaluated_per_task.emplace(
                part_index, std::make_unique<MergeTreeIndexBuildContext::PartEvaluatedPerTask>());
    LOG_DEBUG(log, "Skip indexes are evaluated per read task (tasks of at least {} marks)", min_marks_to_evaluate);
    return true;
}

Pipe ReadFromMergeTree::readFromPool(
    RangesInDataParts parts_with_range,
    const MergeTreeIndexBuildContextPtr & index_build_context,
    Names required_columns,
    PoolSettings pool_settings)
{
    size_t total_rows = parts_with_range.getRowsCountAllParts();

    if (query_info.trivial_limit > 0 && query_info.trivial_limit < total_rows)
        total_rows = query_info.trivial_limit;

    const auto & settings = context->getSettingsRef();

    /// round min_marks_to_read up to nearest multiple of block_size expressed in marks
    /// If granularity is adaptive it doesn't make sense
    /// Maybe it will make sense to add settings `max_block_size_bytes`
    if (block_size.max_block_size_rows && !data.canUseAdaptiveGranularity())
    {
        size_t fixed_index_granularity = (*data_settings)[MergeTreeSetting::index_granularity];
        /// Computed in `UInt128` so that a huge `min_marks_for_concurrent_read` does not wrap into a tiny task size.
        const UInt128 block_rows = block_size.max_block_size_rows;
        const UInt128 min_rows = static_cast<UInt128>(pool_settings.min_marks_for_concurrent_read) * fixed_index_granularity;
        const UInt128 rounded_marks = (min_rows + block_rows - 1) / block_rows * block_rows / fixed_index_granularity;
        pool_settings.min_marks_for_concurrent_read
            = static_cast<size_t>(std::min<UInt128>(rounded_marks, std::numeric_limits<size_t>::max()));
    }

    bool all_parts_are_remote = true;
    bool all_parts_are_local = true;
    for (const auto & part : parts_with_range)
    {
        const bool is_remote = part.data_part->isStoredOnRemoteDisk();
        all_parts_are_local &= !is_remote;
        all_parts_are_remote &= is_remote;
    }

    MergeTreeReadPoolPtr pool;

    bool allow_prefetched_remote = all_parts_are_remote && settings[Setting::allow_prefetched_read_pool_for_remote_filesystem]
        && MergeTreePrefetchedReadPool::checkReadMethodAllowed(reader_settings.read_settings.remote_fs_settings.method);

    bool allow_prefetched_local = all_parts_are_local && settings[Setting::allow_prefetched_read_pool_for_local_filesystem]
        && MergeTreePrefetchedReadPool::checkReadMethodAllowed(reader_settings.read_settings.local_fs_settings.method);

    /** Do not use prefetched read pool if query is trivial limit query.
      * Because time spend during filling per thread tasks can be greater than whole query
      * execution for big tables with small limit.
      */
    bool use_prefetched_read_pool = query_info.trivial_limit == 0 && !query_info.small_limit_above_array_join
        && (allow_prefetched_remote || allow_prefetched_local);

    /// The gating edge guarantees the seal_gate_refiner receives its filter before the first
    /// task cut. TODO: combine with the projection index refiner when both apply.
    if (use_prefetched_read_pool)
    {
        auto prefetched_pool = std::make_shared<MergeTreePrefetchedReadPool>(
            std::move(parts_with_range),
            mutations_snapshot,
            shared_virtual_fields,
            index_read_tasks,
            storage_snapshot,
            query_info.row_level_filter,
            query_info.prewhere_info,
            actions_settings,
            reader_settings,
            required_columns,
            pool_settings,
            block_size,
            context,
            dataflow_cache_updater);

        if (seal_gate_refiner)
            prefetched_pool->setReadRangesRefiner(seal_gate_refiner);
        else
            prefetched_pool->setReadRangesRefiner(createIndexReadRangesRefiner(index_build_context, storage_snapshot->metadata, settings));
        pool = std::move(prefetched_pool);
    }
    else
    {
        auto read_pool = std::make_shared<MergeTreeReadPool>(
            std::move(parts_with_range),
            mutations_snapshot,
            shared_virtual_fields,
            index_read_tasks,
            storage_snapshot,
            query_info.row_level_filter,
            query_info.prewhere_info,
            actions_settings,
            reader_settings,
            required_columns,
            pool_settings,
            block_size,
            context,
            dataflow_cache_updater);

        if (seal_gate_refiner)
            read_pool->setReadRangesRefiner(seal_gate_refiner);
        else
            read_pool->setReadRangesRefiner(createIndexReadRangesRefiner(index_build_context, storage_snapshot->metadata, settings));
        pool = std::move(read_pool);
    }

    LOG_DEBUG(log, "Reading approx. {} rows with {} streams{}", total_rows, pool_settings.threads,
        seal_gate_refiner ? " (gated by a runtime filter seal)" : "");

    /// Seal-gated reading: the sources are replaced by transforms whose input is the seal,
    /// so nothing is read until the build side of the JOIN completes its runtime filter.
    /// One seal is copied to every stream; the copy input is registered on the pipe as
    /// pending and is connected by the join pipeline wiring.
    if (seal_gate_refiner)
    {
        auto seal_header = std::make_shared<const Block>(Block{});
        auto copy_seal = std::make_shared<CopyTransform>(seal_header, pool_settings.threads);
        auto processors = std::make_shared<Processors>();

        auto seal_output_it = copy_seal->getOutputs().begin();
        for (size_t i = 0; i < pool_settings.threads; ++i)
        {
            auto algorithm = std::make_unique<MergeTreeThreadSelectAlgorithm>(i);

            auto processor = std::make_unique<MergeTreeSelectProcessor>(
                pool,
                std::move(algorithm),
                query_info.row_level_filter,
                query_info.prewhere_info,
                index_read_tasks,
                actions_settings,
                reader_settings,
                index_build_context,
                lazy_materializing_rows);

            auto header = std::make_shared<const Block>(processor->getHeader());
            auto transform = std::make_shared<SealGatedReadTransform>(header, std::move(processor), seal_gate_refiner, data.getLogName());

            if (i == 0)
                transform->addTotalRowsApprox(total_rows);

            connect(*(seal_output_it), transform->getSealInput());
            ++seal_output_it;
            processors->emplace_back(std::move(transform));
        }

        InputPort * pending_seal_input = &copy_seal->getInputs().front();
        processors->emplace_back(std::move(copy_seal));

        Pipe pipe(std::move(processors), pending_seal_input);
        if (output_streams_limit && output_streams_limit < pipe.numOutputPorts())
            pipe.resize(output_streams_limit);
        return pipe;
    }

    Pipes pipes;
    for (size_t i = 0; i < pool_settings.threads; ++i)
    {
        auto algorithm = std::make_unique<MergeTreeThreadSelectAlgorithm>(i);

        auto processor = std::make_unique<MergeTreeSelectProcessor>(
            pool,
            std::move(algorithm),
            query_info.row_level_filter,
            query_info.prewhere_info,
            index_read_tasks,
            actions_settings,
            reader_settings,
            index_build_context,
            lazy_materializing_rows);

        auto source = std::make_shared<MergeTreeSource>(std::move(processor), data.getLogName());

        if (i == 0 && !lazy_materializing_rows)
            source->addTotalRowsApprox(total_rows);

        pipes.emplace_back(std::move(source));
    }

    auto pipe = Pipe::unitePipes(std::move(pipes));
    if (output_streams_limit && output_streams_limit < pipe.numOutputPorts())
        pipe.resize(output_streams_limit);
    return pipe;
}

/// The index of `part` if it has the first `num_key_columns` PK columns, `nullptr` otherwise.
/// `optimizeIndexColumns` may drop trailing PK columns, and a reverse read needs the final mark.
static IMergeTreeDataPart::IndexPtr indexWithVirtualRowBound(const IMergeTreeDataPart & part, size_t num_key_columns, bool read_in_reverse)
{
    if (read_in_reverse && !part.index_granularity->hasFinalMark())
        return nullptr;
    auto index = part.getIndex();
    if (index->size() < num_key_columns)
        return nullptr;
    return index;
}

/// PK values at the first mark of `ranges`, or the end mark for a reverse read.
/// Returns `std::nullopt` if the index cannot provide them.
static std::optional<Block> getVirtualRowBound(
    const IMergeTreeDataPart & part, const MarkRanges & ranges, const Block & pk_header, bool read_in_reverse)
{
    const auto index = indexWithVirtualRowBound(part, pk_header.columns(), read_in_reverse);
    if (!index || ranges.empty())
        return std::nullopt;

    const size_t mark_pos = read_in_reverse ? ranges.back().end : ranges.front().begin;
    for (size_t j = 0; j < pk_header.columns(); ++j)
        if ((*index)[j]->size() <= mark_pos)
            return std::nullopt;

    /// Insert via `Field`: the index may have the type before an `ALTER MODIFY COLUMN`
    /// (e.g. `String` vs `LowCardinality(String)`), because a mutation can keep the source part's index.
    auto pk_columns = pk_header.cloneEmptyColumns();
    for (size_t j = 0; j < pk_columns.size(); ++j)
        pk_columns[j]->insert((*(*index)[j])[mark_pos]);
    return pk_header.cloneWithColumns(std::move(pk_columns));
}

static std::optional<Block> getVirtualRowBound(const RangesInDataPart & part_with_ranges, const Block & pk_header, bool read_in_reverse)
{
    return getVirtualRowBound(*part_with_ranges.data_part, part_with_ranges.ranges, pk_header, read_in_reverse);
}

/// Whether `lhs` comes before `rhs` in the table's order, reversed for a reverse read.
static bool virtualRowPrecedes(const Block & lhs, const Block & rhs, const std::vector<bool> & reverse_flags, bool read_in_reverse) // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `KeyDescription::reverse_flags` is std::vector
{
    for (size_t j = 0; j < lhs.columns(); ++j)
    {
        int cmp = lhs.getByPosition(j).column->compareAt(0, 0, *rhs.getByPosition(j).column, /*nan_direction_hint=*/ 1);
        if (!reverse_flags.empty() && reverse_flags[j])
            cmp = -cmp;
        if (cmp != 0)
            return read_in_reverse ? cmp > 0 : cmp < 0;
    }
    return false;
}

/// The virtual row of a `FINAL` merge over `parts`: the least of the parts' bounds (the greatest for a reverse read).
/// Returns `std::nullopt` if the index of some part does not have the bound.
static std::optional<Block> getFinalMergeVirtualRow(
    const RangesInDataParts & parts, const Block & pk_header, const std::vector<bool> & reverse_flags, bool read_in_reverse) // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `KeyDescription::reverse_flags` is std::vector
{
    std::optional<Block> bound;
    for (const auto & part : parts)
    {
        auto part_bound = getVirtualRowBound(part, pk_header, read_in_reverse);
        if (!part_bound)
            return std::nullopt;
        if (!bound || virtualRowPrecedes(*part_bound, *bound, reverse_flags, read_in_reverse))
            bound = std::move(part_bound);
    }
    return bound;
}

/// With `FINAL`, intersecting ranges are split into layers which are read in parallel. Borders between layers
/// are PK values which can be in the middle of a granule, so a border is a tighter bound than the index.
/// Use the border as the virtual row if it has all the needed PK columns.
static std::optional<Block> tightenFinalMergeVirtualRow(
    std::optional<Block> virtual_row,
    const VectorWithMemoryTracking<Field> & border,
    const Block & pk_header,
    const std::vector<bool> & reverse_flags, // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `KeyDescription::reverse_flags` is std::vector
    bool read_in_reverse)
{
    /// A border has as many values as the parts' indexes share, which may be fewer than the virtual row needs.
    if (border.size() < pk_header.columns())
        return virtual_row;

    auto columns = pk_header.cloneEmptyColumns();
    for (size_t j = 0; j < columns.size(); ++j)
        columns[j]->insert(border[j]);
    Block border_row = pk_header.cloneWithColumns(std::move(columns));

    /// The border should always be at least as tight, compare just in case.
    if (!virtual_row || virtualRowPrecedes(*virtual_row, border_row, reverse_flags, read_in_reverse))
        return border_row;
    return virtual_row;
}

static ExpressionActionsPtr getSortingKeyPrefixExpression(const StorageMetadataPtr & metadata, size_t prefix_size);
static size_t getSortedPrefixSizeOfSortingKeyOf(const RangesInDataParts & parts, const StorageMetadataPtr & metadata);

/// Sorts every stream of the pipe, in memory or with temporary files on disk, according to the settings of the query.
/// With a non-zero `limit`, only the first `limit` rows of every stream are needed.
static void sortPipe(Pipe & pipe, const SortDescription & sort_description, const ContextPtr & context, UInt64 limit = 0)
{
    const SortingStep::Settings sort_settings(context->getSettingsRef());
    const size_t num_streams = std::max<size_t>(pipe.numOutputPorts(), 1);

    TemporaryDataOnDiskScopePtr tmp_data_on_disk = nullptr;
    if (auto data = Context::getGlobalContextInstance()->getSharedTempDataOnDisk())
        tmp_data_on_disk = data->childScope({
            .current_metric = CurrentMetrics::TemporaryFilesForSort,
            .bytes_compressed = ProfileEvents::ExternalSortCompressedBytes,
            .bytes_uncompressed = ProfileEvents::ExternalSortUncompressedBytes,
            .num_files = ProfileEvents::ExternalSortWritePart,
            .spilled_to_disk_operator = "sort"},
            sort_settings.temporary_files_buffer_size, sort_settings.temporary_files_codec);

    /// The same limits as in `SortingStep::mergeSorting`.
    const size_t max_bytes_in_block_before_external_sort
        = tmp_data_on_disk ? sort_settings.max_bytes_in_block_before_external_sort / num_streams : 0;
    const size_t max_bytes_in_query_before_external_sort = tmp_data_on_disk ? sort_settings.max_bytes_in_query_before_external_sort : 0;
    size_t min_bytes_in_block_before_external_sort = tmp_data_on_disk ? sort_settings.min_bytes_in_block_before_external_sort : 0;
    if (max_bytes_in_block_before_external_sort)
        min_bytes_in_block_before_external_sort = std::min(min_bytes_in_block_before_external_sort, max_bytes_in_block_before_external_sort);
    if (max_bytes_in_query_before_external_sort)
        min_bytes_in_block_before_external_sort
            = std::min(min_bytes_in_block_before_external_sort, max_bytes_in_query_before_external_sort / num_streams);

    pipe.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<PartialSortingTransform>(header, bindSortDescription(sort_description, *header), limit);
    });

    pipe.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<MergeSortingTransform>(
            header,
            bindSortDescription(sort_description, *header),
            sort_settings.max_block_size,
            sort_settings.max_block_bytes,
            limit,
            /*increase_sort_description_compile_attempts=*/ false,
            sort_settings.max_bytes_before_remerge / num_streams,
            sort_settings.remerge_lowered_memory_bytes_ratio,
            max_bytes_in_block_before_external_sort,
            max_bytes_in_query_before_external_sort,
            min_bytes_in_block_before_external_sort,
            tmp_data_on_disk,
            sort_settings.min_free_disk_space,
            sort_settings.max_external_merge_fan_in);
    });
}

Pipe ReadFromMergeTree::readInOrder(
    RangesInDataParts parts_with_ranges,
    const MergeTreeIndexBuildContextPtr & index_build_context,
    Names required_columns,
    PoolSettings pool_settings,
    ReadType read_type,
    UInt64 read_limit,
    std::optional<size_t> split_index,
    const InputOrderInfoPtr & order_for_parts_with_previous_sorting_key)
{
    /// For reading in order it makes sense to read only
    /// one range per task to reduce number of read rows.
    const bool has_hard_limit_below_one_block = read_type != ReadType::Default && read_limit && read_limit < block_size.max_block_size_rows;
    const bool has_soft_limit_below_one_block = read_type != ReadType::Default && query_task_size_limit && query_task_size_limit < block_size.max_block_size_rows;

    /// The `FINAL` merges do not consume virtual rows: a `FINAL` read gets one per merge instead (see
    /// `spreadMarkRangesAmongStreamsFinal`).
    const bool use_virtual_row = virtual_row_conversion && !isQueryWithFinal()
        && (read_type == ReadType::InOrder || read_type == ReadType::InReverseOrder);
    const bool use_virtual_row_per_block = use_virtual_row && context->getSettingsRef()[Setting::read_in_order_use_virtual_row_per_block];

    if (use_virtual_row_per_block && read_type == ReadType::InReverseOrder)
        reader_settings.force_read_complete_granules = true;

    MergeTreeReadPoolPtr pool;

    /// Used when reading multiple table splits with parallel replicas. The initiator node owns
    /// the decision of which parts are assigned to which split (in particular, because it is
    /// the only node that actually does index analysis by default). It communicates its decision
    /// in response to the announcement request and followers should use that to filter out parts
    /// that don't belong to the given split. This is only relevant for InOrder reading,
    /// because the Default reading mode doesn't split the table into multiple streams.
    /// With the ranges the initiator selected: a follower which skips the index analysis reads whole parts, and the
    /// coordinator assigns it only these ranges, so they also bound the virtual rows. They point into `response`.
    std::optional<InitialAllRangesAnnouncementResponse> response;
    std::optional<MapWithMemoryTracking<std::pair<MergeTreePartInfo, String>, const MarkRanges *>> initiator_selected_parts;

    if (is_parallel_reading_from_replicas)
    {
        const auto & client_info = context->getClientInfo();
        /// Each split gets its own stream_id so the coordinator maintains an independent
        /// ImplInterface instance per split. When splitting, suffix every split with `#split_{i}`.
        /// When the whole table is read by a single pool, keep the bare table name.
        String stream_id = getParallelReplicasStreamId();
        if (split_index)
            stream_id += fmt::format("#split_{}", *split_index);

        ParallelReadingExtension extension{
            all_ranges_callback.value(),
            read_task_callback.value(),
            number_of_current_replica.value_or(client_info.number_of_current_replica),
            getReplicasCountForParallelReading(),
            std::move(stream_id)};

        CoordinationMode mode = read_type == ReadType::InOrder
            ? CoordinationMode::WithOrder
            : CoordinationMode::ReverseOrder;

        auto in_order_pool = std::make_shared<MergeTreeReadPoolParallelReplicasInOrder>(
            extension,
            mode,
            parts_with_ranges,
            mutations_snapshot,
            shared_virtual_fields,
            index_read_tasks,
            has_hard_limit_below_one_block,
            has_soft_limit_below_one_block,
            storage_snapshot,
            query_info.row_level_filter,
            query_info.prewhere_info,
            actions_settings,
            reader_settings,
            required_columns,
            pool_settings,
            block_size,
            context);

        in_order_pool->setReadRangesRefiner(addQueryConditionCacheReadRangesRefiner(
            query_condition_cache_read_ranges,
            createIndexReadRangesRefiner(index_build_context, storage_snapshot->metadata, context->getSettingsRef())));

        bool all_parts_evaluated_per_task = false;
        if (setEvaluateSkipIndexesPerTask(index_build_context))
        {
            /// The pool starts every part with tasks of 1, 2, 4... marks, so the first task of a part would decide per
            /// part, while its later tasks may be large enough. Then the tasks of the parts of this split evaluate over
            /// their own ranges, the first ones reading a few granules more. Each split of the read has its own pool.
            const size_t min_marks = index_build_context->min_marks_to_evaluate_skip_indexes_per_task;
            if (min_marks && in_order_pool->getMinMarksPerTask() >= min_marks)
            {
                index_build_context->setPartsEvaluatedPerTask(in_order_pool->getPartsRanges());
                all_parts_evaluated_per_task = true;
                LOG_DEBUG(log, "Skip indexes are evaluated per read task in the {} parts of a split of a read in order",
                    in_order_pool->getPartsRanges().size());
            }
        }

        /// The response tells us exactly which parts this stream owns: phantom parts are skipped
        /// during source construction below, so the pool never sees `getTask` for them.
        /// Ordered modes always get the response; the flag only says what this replica uses it for.
        const bool wants_analyzed_ranges
            = index_build_context && index_build_context->needs_analyzed_ranges && !all_parts_evaluated_per_task;
        response = extension.sendInitialRequest(
            mode,
            in_order_pool->buildAnnouncementDescriptions(),
            /*mark_segment_size=*/0,
            in_order_pool->getMinMarksPerRequest(),
            wants_analyzed_ranges);

        if (response)
        {
            initiator_selected_parts.emplace();
            for (const auto & part : response->parts)
                initiator_selected_parts->emplace(std::pair{part.info, part.projection_name}, &part.ranges);

            if (wants_analyzed_ranges)
                setAnalyzedSkipIndexReadRanges(*index_build_context, parts_with_ranges, response->parts);
        }

        pool = std::move(in_order_pool);
    }
    else
    {
        auto in_order_pool = std::make_shared<MergeTreeReadPoolInOrder>(
            has_hard_limit_below_one_block,
            has_soft_limit_below_one_block,
            read_type,
            parts_with_ranges,
            mutations_snapshot,
            shared_virtual_fields,
            index_read_tasks,
            storage_snapshot,
            query_info.row_level_filter,
            query_info.prewhere_info,
            actions_settings,
            reader_settings,
            required_columns,
            pool_settings,
            block_size,
            context,
            dataflow_cache_updater);

        if (seal_gate_refiner)
            in_order_pool->setReadRangesRefiner(seal_gate_refiner);
        else
            in_order_pool->setReadRangesRefiner(
                createIndexReadRangesRefiner(index_build_context, storage_snapshot->metadata, context->getSettingsRef()));
        pool = std::move(in_order_pool);
    }

    /// If parallel replicas enabled, set total rows in progress here only on initiator with local plan
    /// Otherwise rows will counted multiple times
    const UInt64 in_order_limit = query_info.input_order_info ? query_info.input_order_info->limit : 0;
    const bool set_total_rows_approx
        = !lazy_materializing_rows && (!is_parallel_reading_from_replicas || isParallelReplicasLocalPlanForInitiator());

    const Block pk_header = use_virtual_row ? makeVirtualRowHeader() : Block{};

    /// The rows of a part that was written before the sorting key of the table was changed by ALTER are in the order
    /// of a previous sorting key. If the caller needs every stream in the order of the current one, they are sorted here.
    ExpressionActionsPtr sorting_key_prefix_expr;
    SortDescription sort_description_for_parts_with_previous_sorting_key;
    UInt64 limit_for_parts_with_previous_sorting_key = 0;
    if (order_for_parts_with_previous_sorting_key)
    {
        const size_t prefix_size = order_for_parts_with_previous_sorting_key->used_prefix_of_sorting_key_size;
        const int direction = order_for_parts_with_previous_sorting_key->direction;
        const auto & sorting_columns = storage_snapshot->metadata->getSortingKey().column_names;
        const auto reverse_flags = storage_snapshot->metadata->getSortingKeyReverseFlags();

        /// The limit of the order is set only if nothing filters the rows above the reading, but the filter of `SAMPLE`
        /// is added in `initializePipeline`, after the rows have been sorted here: keeping only the first rows would
        /// lose the rows that pass it.
        if (!getAnalysisResult().sampling.use_sampling)
            limit_for_parts_with_previous_sorting_key = order_for_parts_with_previous_sorting_key->limit;

        sorting_key_prefix_expr = getSortingKeyPrefixExpression(storage_snapshot->metadata, prefix_size);
        sort_description_for_parts_with_previous_sorting_key.reserve(prefix_size);
        for (size_t i = 0; i < prefix_size; ++i)
        {
            const bool is_reversed = !reverse_flags.empty() && reverse_flags[i];
            sort_description_for_parts_with_previous_sorting_key.emplace_back(sorting_columns[i], is_reversed ? -direction : direction);
        }
    }

    Pipes pipes;
    for (size_t i = 0; i < parts_with_ranges.size(); ++i)
    {
        const auto & part_with_ranges = parts_with_ranges[i];

        /// On followers, skip constructing source processors for parts the initiator's stream
        /// doesn't own. Projection parts are keyed by parent part info + projection name. If the
        /// initiator didn't send a response (older protocol), `initiator_selected_parts` is
        /// nullopt and we build sources for every part (legacy behavior).
        const MarkRanges * selected_ranges = &part_with_ranges.ranges;
        if (initiator_selected_parts)
        {
            const bool is_projection = part_with_ranges.data_part->isProjectionPart();
            const auto & part_info_for_check = is_projection ? part_with_ranges.parent_part->info : part_with_ranges.data_part->info;
            const String & projection_name_for_check = is_projection ? part_with_ranges.data_part->name : "";
            const auto it = initiator_selected_parts->find({part_info_for_check, projection_name_for_check});
            if (it == initiator_selected_parts->end())
                continue;
            selected_ranges = it->second;
        }

        UInt64 total_rows = part_with_ranges.getRowsCount();
        if (query_info.trivial_limit > 0 && query_info.trivial_limit < total_rows)
            total_rows = query_info.trivial_limit;
        else if (in_order_limit > 0 && in_order_limit < total_rows)
            total_rows = in_order_limit;

        LOG_TRACE(log, "Reading {} ranges in{}order from part {}, approx. {} rows starting from {}",
            part_with_ranges.ranges.size(),
            read_type == ReadType::InReverseOrder ? " reverse " : " ",
            part_with_ranges.data_part->name, total_rows,
            part_with_ranges.data_part->index_granularity->getMarkStartingRow(part_with_ranges.ranges.front().begin));

        MergeTreeSelectAlgorithmPtr algorithm;
        if (read_type == ReadType::InReverseOrder)
            algorithm = std::make_unique<MergeTreeInReverseOrderSelectAlgorithm>(i);
        else
            algorithm = std::make_unique<MergeTreeInOrderSelectAlgorithm>(i);

        auto processor = std::make_unique<MergeTreeSelectProcessor>(
            pool,
            std::move(algorithm),
            query_info.row_level_filter,
            query_info.prewhere_info,
            index_read_tasks,
            actions_settings,
            reader_settings,
            index_build_context,
            lazy_materializing_rows);

        /// The merge of FINAL takes a non-zero level as a promise that the part has no rows with the same value
        /// of the sorting key. A part with a previous sorting key was merged by that key, so it promises nothing.
        processor->addPartLevelToChunk(
            isQueryWithFinal() && part_with_ranges.data_part->getSortingKeyVersion() == storage_snapshot->metadata->getSortingKeyVersion());

        if (use_virtual_row_per_block)
            processor->setVirtualRowConversions(virtual_row_conversion, pk_header, read_type == ReadType::InReverseOrder);

        Pipe pipe;
        if (seal_gate_refiner)
        {
            /// Seal-gated reading: the source is replaced by a transform whose input is the
            /// seal, so nothing is read until the build side of the JOIN completes its runtime
            /// filter. Every part contributes its own pending seal input; the join pipeline
            /// wiring fans one seal out to all of them.
            auto header = std::make_shared<const Block>(processor->getHeader());
            auto gated_source = std::make_shared<SealGatedReadTransform>(header, std::move(processor), seal_gate_refiner, data.getLogName());
            if (set_total_rows_approx)
                gated_source->addTotalRowsApprox(total_rows);

            InputPort * pending_seal_input = &gated_source->getSealInput();
            auto gated_processors = std::make_shared<Processors>();
            gated_processors->emplace_back(std::move(gated_source));
            pipe = Pipe(std::move(gated_processors), pending_seal_input);
        }
        else
        {
            auto source = std::make_shared<MergeTreeSource>(std::move(processor), data.getLogName());
            if (set_total_rows_approx)
                source->addTotalRowsApprox(total_rows);

            pipe = Pipe(std::move(source));
        }

        if (use_virtual_row)
        {
            if (auto pk_block = getVirtualRowBound(*part_with_ranges.data_part, *selected_ranges, pk_header, read_type == ReadType::InReverseOrder))
            {
                pipe.addSimpleTransform([&](const SharedHeader & header)
                {
                    return std::make_shared<VirtualRowTransform>(header, *pk_block, virtual_row_conversion);
                });
            }
        }

        if (read_type == ReadType::InReverseOrder)
        {
            pipe.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<ReverseTransform>(header);
            });
        }

        if (sorting_key_prefix_expr
            && part_with_ranges.data_part->getSortedPrefixSizeOfSortingKeyOf(storage_snapshot->metadata) < sort_description_for_parts_with_previous_sorting_key.size())
        {
            const Block header_before_sorting = pipe.getHeader();

            pipe.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<ExpressionTransform>(header, sorting_key_prefix_expr);
            });

            sortPipe(pipe, sort_description_for_parts_with_previous_sorting_key, context, limit_for_parts_with_previous_sorting_key);

            /// The expression of the sorting key has added columns and has put its own columns first.
            /// All the streams have to have the same header, so restore the one that the stream had.
            ActionsDAG restore_header_dag(pipe.getHeader().getColumnsWithTypeAndName());
            ActionsDAG::NodeRawConstPtrs restored_outputs;
            restored_outputs.reserve(header_before_sorting.columns());
            for (const auto & column : header_before_sorting)
                restored_outputs.push_back(&restore_header_dag.findInOutputs(column.name));
            restore_header_dag.getOutputs() = std::move(restored_outputs);

            auto restore_header = std::make_shared<ExpressionActions>(std::move(restore_header_dag));
            pipe.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<ExpressionTransform>(header, restore_header);
            });
        }

        pipes.emplace_back(std::move(pipe));
    }

    /// An empty pipe is returned as is; the caller in `spreadMarkRangesAmongStreamsWithOrder` filters out
    /// empty pipes, and `initializePipeline` substitutes a `NullSource` for an empty top-level pipe.
    return Pipe::unitePipes(std::move(pipes));
}

Pipe ReadFromMergeTree::read(
    RangesInDataParts parts_with_range,
    const MergeTreeIndexBuildContextPtr & index_build_context,
    Names required_columns,
    ReadType read_type,
    size_t max_streams,
    size_t min_marks_for_concurrent_read,
    bool use_uncompressed_cache,
    size_t min_marks_per_task_at_read_end)
{
    const auto & settings = context->getSettingsRef();
    size_t sum_marks = parts_with_range.getMarksCountAllParts();

    const size_t total_query_nodes = is_parallel_reading_from_replicas ? getReplicasCountForParallelReading() : 1;

    PoolSettings pool_settings{
        .threads = max_streams,
        .sum_marks = sum_marks,
        .min_marks_for_concurrent_read = min_marks_for_concurrent_read,
        .min_marks_per_task_at_read_end = min_marks_per_task_at_read_end,
        .preferred_block_size_bytes = settings[Setting::preferred_block_size_bytes],
        .use_uncompressed_cache = use_uncompressed_cache,
        .use_columns_cache = settings[Setting::use_columns_cache],
        .use_const_size_tasks_for_remote_reading = settings[Setting::merge_tree_use_const_size_tasks_for_remote_reading],
        .total_query_nodes = total_query_nodes,
    };

    if (read_type == ReadType::ParallelReplicas)
        return readFromPoolParallelReplicas(
            std::move(parts_with_range), index_build_context, std::move(required_columns), std::move(pool_settings));

    /// Reading from default thread pool is beneficial for remote storage because of new prefetches.
    if (read_type == ReadType::Default && (max_streams > 1 || checkAllPartsOnRemoteFS(parts_with_range)))
        return readFromPool(
            std::move(parts_with_range), index_build_context, std::move(required_columns), std::move(pool_settings));

    auto pipe = readInOrder(parts_with_range, index_build_context, required_columns, pool_settings, read_type, /*limit=*/0);

    /// Use ConcatProcessor to concat sources together.
    /// It is needed to read in parts order (and so in PK order) if single thread is used.
    if (read_type == ReadType::Default && pipe.numOutputPorts() > 1)
        pipe.addTransform(std::make_shared<ConcatProcessor>(pipe.getSharedHeader(), pipe.numOutputPorts()));

    return pipe;
}

namespace
{

struct PartRangesReadInfo
{
    VectorWithMemoryTracking<size_t> sum_marks_in_parts;

    size_t sum_marks = 0;
    size_t total_rows = 0;
    size_t adaptive_parts = 0;
    size_t index_granularity_bytes = 0;
    size_t max_marks_to_use_cache = 0;
    size_t min_rows_for_concurrent_read = 0;
    size_t min_bytes_for_concurrent_read = 0;
    size_t min_marks_for_concurrent_read = 0;
    bool use_uncompressed_cache = false;
    bool use_columns_cache = false;

    PartRangesReadInfo(
        const RangesInDataParts & parts,
        const Settings & settings,
        const MergeTreeSettings & data_settings)
    {
        /// Count marks for each part.
        sum_marks_in_parts.resize(parts.size());

        for (size_t i = 0; i < parts.size(); ++i)
        {
            total_rows += parts[i].getRowsCount();
            sum_marks_in_parts[i] = parts[i].getMarksCount();
            sum_marks += sum_marks_in_parts[i];

            if (parts[i].data_part->index_granularity_info.mark_type.adaptive)
                ++adaptive_parts;
        }

        if (adaptive_parts > parts.size() / 2)
            index_granularity_bytes = data_settings[MergeTreeSetting::index_granularity_bytes];

        max_marks_to_use_cache = MergeTreeDataSelectExecutor::roundRowsOrBytesToMarks(
            settings[Setting::merge_tree_max_rows_to_use_cache],
            settings[Setting::merge_tree_max_bytes_to_use_cache],
            data_settings[MergeTreeSetting::index_granularity],
            index_granularity_bytes);

        auto all_parts_on_remote_disk = checkAllPartsOnRemoteFS(parts);

        if (all_parts_on_remote_disk)
        {
            min_rows_for_concurrent_read = settings[Setting::merge_tree_min_rows_for_concurrent_read_for_remote_filesystem];
            min_bytes_for_concurrent_read = settings[Setting::merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem];
        }
        else
        {
            min_rows_for_concurrent_read = settings[Setting::merge_tree_min_rows_for_concurrent_read];
            min_bytes_for_concurrent_read = settings[Setting::merge_tree_min_bytes_for_concurrent_read];
        }

        min_marks_for_concurrent_read = MergeTreeDataSelectExecutor::minMarksForConcurrentRead(
            min_rows_for_concurrent_read, min_bytes_for_concurrent_read,
            data_settings[MergeTreeSetting::index_granularity], index_granularity_bytes, settings[Setting::merge_tree_min_read_task_size], sum_marks);

        use_uncompressed_cache = settings[Setting::use_uncompressed_cache];
        if (sum_marks > max_marks_to_use_cache)
            use_uncompressed_cache = false;

        use_columns_cache = settings[Setting::use_columns_cache];
    }
};

/// How many streams a read in order of the given parts uses when `num_streams` are requested.
size_t numStreamsForReadInOrder(size_t num_streams, const PartRangesReadInfo & info, size_t parts)
{
    if (num_streams > 1)
    {
        /// Reduce num_streams if requested value is unnecessarily large.
        ///
        /// Additional increase of streams number in case of skewed parts, like it's
        /// done in `spreadMarkRangesAmongStreams` won't affect overall performance
        /// due to the single downstream `MergingSortedTransform`.
        /// As in `spreadMarkRangesAmongStreams`, the comparison avoids the overflow of
        /// `num_streams * info.min_marks_for_concurrent_read`.
        if (info.sum_marks / info.min_marks_for_concurrent_read < num_streams && parts < num_streams)
        {
            num_streams = std::max(
                info.sum_marks / info.min_marks_for_concurrent_read + (info.sum_marks % info.min_marks_for_concurrent_read != 0), parts);
        }
    }
    return num_streams;
}

}

size_t ReadFromMergeTree::getTasksForParallelReplicas(const RangesInDataParts & parts_with_ranges, size_t streams, size_t replicas) const
{
    const auto & settings = context->getSettingsRef();
    PartRangesReadInfo info(parts_with_ranges, settings, *data_settings);
    if (info.sum_marks == 0)
        return 0;

    const bool in_order = query_info.input_order_info != nullptr;
    streams = std::max<size_t>(streams, 1);
    if (in_order)
        streams = numStreamsForReadInOrder(streams, info, parts_with_ranges.size());

    const size_t min_read_task_size = settings[Setting::merge_tree_min_read_task_size];
    const size_t bound = replicas > 1
        ? minMarksPerTaskCapForParallelReplicas(
              info.sum_marks, streams, replicas, settings[Setting::parallel_replicas_batches_per_replica], min_read_task_size)
        : 0;

    size_t min_marks_per_task = info.min_marks_for_concurrent_read;
    if (bound)
    {
        /// For a part on a remote disk a pool raises the task by the size of the columns it reads
        /// (`merge_tree_min_bytes_per_task_for_remote_reading`), but to no more than
        /// `sum_marks / (threads * replicas) / 2` (see `calculateMinMarksPerTask`), and with
        /// `parallel_replicas_min_bytes_per_task` a task of a read not in order is not smaller than a size in bytes,
        /// limited the same way. The sizes are not looked at here.
        /// A read not in order with raised tasks still has two of them for every stream of every replica, so it passes
        /// the check with either size and is counted in the smallest tasks. The pool of a read in order uses the biggest
        /// task of any of its parts for all of them, and a request of a small read is limited by the task, not by the
        /// bound: such a read is counted in the biggest tasks a pool may use.
        if (in_order && std::ranges::any_of(parts_with_ranges, [](const auto & part) { return part.data_part->isStoredOnRemoteDisk(); }))
            min_marks_per_task = std::max(min_marks_per_task, info.sum_marks / (streams * replicas) / 2);
        min_marks_per_task = std::min(min_marks_per_task, bound);
    }
    min_marks_per_task = std::max<size_t>(min_marks_per_task, 1);

    if (!in_order)
        return info.sum_marks / min_marks_per_task;

    /// A read in order has a pool for every stream (a read without the local plan is counted the same). A request to a
    /// pool gets the same number of marks of each of its parts: a task, or the bound of a request divided among the parts
    /// if a task of each would be more than the bound (see `MergeTreeReadPoolParallelReplicasInOrder`). So a pool has
    /// tasks for as long as a part of it lasts. This is an estimate: the parts are taken as equal, and every stream as
    /// reading `parts / streams` of them, rounded up. One stream has one pool of all the parts, which lasts exactly as
    /// long as the biggest of them.
    const size_t parts_of_stream = (parts_with_ranges.size() + streams - 1) / streams;
    const size_t marks_of_part
        = streams == 1 ? *std::ranges::max_element(info.sum_marks_in_parts) : info.sum_marks / streams / parts_of_stream;

    size_t marks_of_part_in_request = min_marks_per_task;
    if (bound)
        marks_of_part_in_request = std::min(marks_of_part_in_request, std::max(bound / parts_of_stream, min_read_task_size));

    return streams * (marks_of_part / marks_of_part_in_request);
}

/// The expression of the first `prefix_size` sorting key columns. It keeps its input columns.
/// It is cut from the analyzed sorting key, whose column names the sort descriptions use: analyzing the key again in
/// the query context can name them differently, e.g. `nullIn` instead of `in` with `transform_null_in`.
static ExpressionActionsPtr getSortingKeyPrefixExpression(const StorageMetadataPtr & metadata, size_t prefix_size)
{
    const auto & sorting_key = metadata->getSortingKey();
    auto dag = sorting_key.expression->getActionsDAG().clone();
    dag.removeUnusedActions(Names(sorting_key.column_names.begin(), sorting_key.column_names.begin() + prefix_size));
    for (const auto * input : dag.getInputs())
        dag.addOrReplaceInOutputs(*input);
    return std::make_shared<ExpressionActions>(std::move(dag), sorting_key.expression->getSettings());
}

Pipe ReadFromMergeTree::readByLayers(
    const RangesInDataParts & parts_with_ranges,
    SplitPartsByRanges split_parts,
    const MergeTreeIndexBuildContextPtr & index_build_context,
    const Names & column_names,
    const InputOrderInfoPtr & input_order_info)
{
    const auto & settings = context->getSettingsRef();

    LOG_TRACE(log, "Spreading mark ranges among streams (reading by layers)");

    PartRangesReadInfo info(parts_with_ranges, settings, *data_settings);
    if (0 == info.sum_marks)
        return {};

    if (!split_parts.streams.empty())
    {
        /// Layers of whole partitions, each read by several streams (see `optimizeJoinByPartitions`).
        /// The join above takes exactly `streams[i]` ports of the layer `i`, also if the layer is empty.
        if (reader_settings.read_in_order || !split_parts.borders.empty() || split_parts.streams.size() != split_parts.layers.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Only layers of whole partitions which are not read in order can have several streams");

        Pipes pipes;
        pipes.reserve(split_parts.layers.size());
        for (size_t i = 0; i < split_parts.layers.size(); ++i)
        {
            auto pipe = read(
                std::move(split_parts.layers[i]),
                index_build_context,
                column_names,
                ReadType::Default,
                split_parts.streams[i],
                info.min_marks_for_concurrent_read,
                info.use_uncompressed_cache);

            if (pipe.numOutputPorts() != split_parts.streams[i])
                pipe.resize(split_parts.streams[i]);

            pipes.emplace_back(std::move(pipe));
        }

        return Pipe::unitePipes(std::move(pipes));
    }

    /// The layers with borders are ranges of the primary key of the table, and the streams of a layer that is read in order
    /// are merged by the sorting key of the table. Nothing makes such layers when the primary index of some parts is for
    /// another primary key, see `hasPartsWithPreviousSortingKey`. The layers of whole partitions that are not read in order
    /// (see `optimizeJoinByPartitions`) do not depend on the sorting key.
    for (const auto & part : parts_with_ranges)
        if ((reader_settings.read_in_order || !split_parts.borders.empty())
            && part.data_part->getSortingKeyVersion() != storage_snapshot->metadata->getSortingKeyVersion())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Part {} with the sorting key of version {} cannot be read in the order of the sorting key of version {}",
                part.data_part->name, part.data_part->getSortingKeyVersion(), storage_snapshot->metadata->getSortingKeyVersion());

    ReadingInOrderStepGetter reading_step_getter;
    Names in_order_column_names_to_read;
    SortDescription sort_description;

    if (reader_settings.read_in_order)
    {
        /// Only the prefix of the sorting key that the streams of a layer are merged by and the layers are filtered by
        /// is computed, so that the other sorting key columns are not read.
        size_t prefix_size = input_order_info->used_prefix_of_sorting_key_size;
        for (const auto & border : split_parts.borders)
            prefix_size = std::max(prefix_size, border.size());
        auto sorting_expr = getSortingKeyPrefixExpression(storage_snapshot->metadata, prefix_size);
        const auto sorting_key_prefix_columns = sorting_expr->getRequiredColumns();

        /// `PREWHERE` runs before the sorting expression added below and may have removed an input
        /// column that the sorting key needs. Prohibit removing those inputs; the sorting expression
        /// keeps them, and they are dropped when the pipe header is converted to the step header.
        /// Same reasoning as in `spreadMarkRangesAmongStreamsWithOrder`.
        if (query_info.prewhere_info || query_info.row_level_filter)
        {
            NameSet sorting_key_columns(sorting_key_prefix_columns.begin(), sorting_key_prefix_columns.end());
            restorePrewhereInputs(query_info.row_level_filter.get(), query_info.prewhere_info.get(), sorting_key_columns);
        }

        NameSet column_names_set(column_names.begin(), column_names.end());
        in_order_column_names_to_read = column_names;

        /// Add columns needed to calculate the sorting expression
        for (const auto & column_name : sorting_key_prefix_columns)
        {
            if (column_names_set.contains(column_name))
                continue;

            in_order_column_names_to_read.push_back(column_name);
            column_names_set.insert(column_name);
        }
        const auto & sorting_columns = storage_snapshot->metadata->getSortingKey().column_names;
        std::vector<bool> reverse_flags = storage_snapshot->metadata->getSortingKeyReverseFlags(); // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `KeyDescription::reverse_flags` is std::vector

        sort_description.compile_sort_description = settings[Setting::compile_sort_description];
        sort_description.min_count_to_compile_sort_description = settings[Setting::min_count_to_compile_sort_description];

        sort_description.reserve(input_order_info->used_prefix_of_sorting_key_size);
        for (size_t i = 0; i < input_order_info->used_prefix_of_sorting_key_size; ++i)
        {
            if (!reverse_flags.empty() && reverse_flags[i])
                sort_description.emplace_back(sorting_columns[i], input_order_info->direction * -1);
            else
                sort_description.emplace_back(sorting_columns[i], input_order_info->direction);
        }

        ReadType in_order_read_type = input_order_info->direction > 0 ? ReadType::InOrder : ReadType::InReverseOrder;

        reading_step_getter
            = [this, &index_build_context, &in_order_column_names_to_read, &info, sorting_expr, &sort_description, in_order_read_type](auto parts)
        {
            auto pipe = this->read(
                std::move(parts),
                index_build_context,
                in_order_column_names_to_read,
                in_order_read_type,
                1 /* num_streams */,
                0 /* min_marks_for_concurrent_read */,
                info.use_uncompressed_cache);

            if (pipe.empty())
            {
                auto header = std::make_shared<const Block>(MergeTreeSelectProcessor::transformHeader(
                    storage_snapshot->getSampleBlockForColumns(in_order_column_names_to_read),
                    query_info.row_level_filter,
                    query_info.prewhere_info));
                pipe = Pipe(std::make_shared<NullSource>(header));
            }

            pipe.addSimpleTransform([sorting_expr](const SharedHeader & header)
            {
                return std::make_shared<ExpressionTransform>(header, sorting_expr);
            });

            if (pipe.numOutputPorts() != 1)
            {
                auto transform = std::make_shared<MergingSortedTransform>(
                    pipe.getSharedHeader(),
                    pipe.numOutputPorts(),
                    bindSortDescription(sort_description, pipe.getHeader()),
                    block_size.max_block_size_rows,
                    /*max_block_size_bytes=*/ 0,
                    /*max_dynamic_subcolumns*/ std::nullopt,
                    SortingQueueStrategy::Batch,
                    /*limit=*/ 0,
                    /*always_read_till_end=*/ false,
                    /*out_row_sources_buf=*/ nullptr,
                    /*use_average_block_sizes=*/ false,
                    /*apply_virtual_row_conversions=*/ false);

                pipe.addTransform(std::move(transform));
            }

            return pipe;
        };
    }
    else
    {
        reading_step_getter = [this, &index_build_context, &column_names, &info](auto parts)
        {
            return this->read(
                std::move(parts),
                index_build_context,
                column_names,
                ReadType::Default,
                1 /* num_streams */,
                info.min_marks_for_concurrent_read,
                info.use_uncompressed_cache);
        };
    }

    auto pipes = ::readByLayers(
        std::move(split_parts),
        storage_snapshot->metadata->getPrimaryKey(),
        std::move(reading_step_getter),
        context);
    return Pipe::unitePipes(std::move(pipes));
}

/// Whether the whole-part size of a column can be scaled by the fraction of selected rows.
///
/// A variable-width type cannot: large values may be concentrated entirely in the selected range.
/// Neither can `LowCardinality`, whose dictionary is written per part rather than per row, so
/// reading a handful of rows still pulls in the dictionary that serves them.
/// `DataTypeLowCardinality::haveMaximumSizeOfValue` delegates to the dictionary type, so a
/// fixed-size dictionary would otherwise pass the width check.
static bool canScaleSizeBySelectedRows(const IDataType & type)
{
    if (!type.haveMaximumSizeOfValue())
        return false;

    /// `LowCardinality` may sit below `Array`, `Nullable`, `Tuple` and friends.
    return !anyInTypeTree(type, [](const IDataType & node) { return node.lowCardinality(); });
}

/// Mirrors `injectRequiredColumnsRecursively`: a column that is absent from a part is filled from its
/// default expression, and evaluating that expression may require reading other physical columns of
/// the part. Returns true when at least one physical column has to be read for `column_name`.
///
/// A default that expands to no physical identifiers - an explicit `ALTER TABLE ... ADD COLUMN c UInt8
/// DEFAULT 0`, or the implicit type default of a newly added column - reads nothing, so such a column
/// costs no bytes and does not have to disable the estimate.
template <typename TryGetColumnInPart>
static bool missingColumnReadsPhysicalColumns(
    const String & column_name,
    const StorageSnapshotPtr & storage_snapshot,
    const GetColumnsOptions & storage_options,
    const TryGetColumnInPart & try_get_column_in_part,
    bool share_nested,
    NameSet & visited)
{
    /// Defaults can be cyclic, and the expression can be arbitrarily deep.
    checkStackSize();

    if (!visited.emplace(column_name).second)
        return false;

    if (try_get_column_in_part(column_name))
        return true;

    const auto col_in_storage = storage_snapshot->tryGetColumn(storage_options, column_name);

    /// The part may predate a metadata-only `ALTER MODIFY COLUMN`, so it stores the parent column but
    /// not the requested subcolumn of the new type. The reader then reads the parent and extracts the
    /// subcolumn from it.
    if (col_in_storage && col_in_storage->isSubcolumn() && try_get_column_in_part(col_in_storage->getNameInStorage()))
        return true;

    auto column_default = storage_snapshot->getDefault(column_name);
    /// A subcolumn has no default expression of its own: it is extracted from the evaluated default of
    /// the column in storage (see `IMergeTreeReader::evaluateMissingDefaults`).
    if (!column_default && col_in_storage && col_in_storage->isSubcolumn())
        column_default = storage_snapshot->getDefault(col_in_storage->getNameInStorage());

    if (share_nested && !col_in_storage && !column_default)
    {
        for (const auto & member : storage_snapshot->metadata->getColumns().getNested(column_name))
            if (isArray(member.type)
                && missingColumnReadsPhysicalColumns(
                    member.name, storage_snapshot, storage_options, try_get_column_in_part, share_nested, visited))
                return true;
        return false;
    }

    if (!column_default || !column_default->expression)
        return false;

    IdentifierNameSet identifiers;
    column_default->expression->collectIdentifierNames(identifiers);

    for (const auto & identifier : identifiers)
    {
        if (missingColumnReadsPhysicalColumns(identifier, storage_snapshot, storage_options, try_get_column_in_part, share_nested, visited))
            return true;
    }

    return false;
}

/// Which of the two sizes a part records for a column the estimate below should sum up.
enum class ReadBytesKind : uint8_t
{
    /// The bytes the values occupy once decoded, i.e. the amount of work the pipeline does.
    Uncompressed,
    /// The bytes the values occupy on disk, i.e. the amount of data the read pulls in.
    Compressed,
};

/// Estimate the size of `column_names` over the mark ranges actually selected in `parts_with_ranges`.
///
/// Returns nullopt if the estimate cannot be made conservatively, in which case the caller must not
/// rely on it.
///
/// `kind` picks which size to sum, and the choice belongs to the caller's question. Stream capping
/// wants `Uncompressed`: the per-stream overhead it trades against is proportional to the work done
/// per stream, which scales with the number of values processed, not with how well they compress. A
/// highly compressible column (e.g. a constant `UInt64` under `ZSTD(9)`, ~1400x) is tiny on disk yet
/// still feeds every row through PREWHERE, expressions and aggregation. Sizing a read against a
/// byte threshold wants `Compressed`, which is what the read actually pulls off disk.
static std::optional<size_t> estimateReadBytes(
    const RangesInDataParts & parts_with_ranges,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot,
    const ContextPtr & context,
    const Settings & settings,
    ReadBytesKind kind)
{
    const auto size_of = [kind](const ColumnSize & column_size)
    { return kind == ReadBytesKind::Compressed ? column_size.data_compressed : column_size.data_uncompressed; };

    const bool use_subcolumn_sizes = settings[Setting::allow_calculating_subcolumns_sizes_for_merge_tree_reading];
    const auto & virtuals = storage_snapshot->metadata->virtuals;
    const auto & table_columns = storage_snapshot->metadata->getColumns();

    /// A metadata-only `ALTER TABLE ... RENAME COLUMN` does not rewrite the part: until the mutation
    /// is applied the part still holds the old name, and the reader resolves the new name through
    /// `AlterConversions`. Resolve it the same way here, otherwise the whole scan would be treated
    /// as unknown. Other mutation kinds do not rename anything, so skip the work when there are none.
    const bool resolve_renames = mutations_snapshot && mutations_snapshot->hasMetadataMutations();
    const auto storage_options = GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns();

    size_t total_bytes = 0;

    for (const auto & part : parts_with_ranges)
    {
        const auto & data_part = *part.data_part;

        const size_t part_marks = data_part.getMarksCount();
        if (part_marks == 0)
            continue;

        AlterConversionsPtr alter_conversions;
        /// A projection part carries a fake data version, which makes every mutation look pending,
        /// so the conversions computed for it would not describe its data. `injectRequiredColumns`
        /// skips them for the same reason.
        if (resolve_renames && !data_part.isProjectionPart())
            alter_conversions = MergeTreeData::getAlterConversionsForPart(part.data_part, mutations_snapshot, context
#if CLICKHOUSE_CLOUD
                , context->getAccess()->getEnabledMaskingPolicies()
#endif
            );

        const bool share_nested = (*data_part.storage.getSettings())[MergeTreeSetting::share_nested_offsets];

        /// The name of a requested column as it is stored in this particular part.
        auto try_get_column_in_part = [&](const String & col_name) -> std::optional<NameAndTypePair>
        {
            auto col = data_part.tryGetColumnForTable(col_name, table_columns);

            if (!alter_conversions)
                return col;

            const auto col_in_storage = storage_snapshot->tryGetColumn(storage_options, col_name);
            if (!col_in_storage)
                return col;

            auto name_in_part = col_in_storage->getNameInStorage();
            if (!col && alter_conversions->isColumnRenamed(name_in_part))
            {
                name_in_part = alter_conversions->getColumnOldName(name_in_part);
                col = col_in_storage->isSubcolumn()
                    ? data_part.tryGetColumn(Nested::concatenateName(name_in_part, col_in_storage->getSubcolumnName()))
                    : data_part.getColumnsDescription().tryGetPhysical(name_in_part);
            }

            /// A pending `DROP COLUMN` leaves the data in the part, but it is stale: the reader treats
            /// such a column as missing and fills it from the default expression, which may read wide
            /// physical columns this estimate knows nothing about. That happens when a column is
            /// dropped and re-added under the same name, so the name alone does not tell them apart.
            if (col && alter_conversions->isColumnDropped(name_in_part, share_nested))
                return {};

            return col;
        };

        /// Only a fraction of the part may survive primary key / partition pruning. Scaling by it
        /// keeps the cap meaningful for selective queries, which would otherwise be sized as if the
        /// whole part were read.
        const size_t selected_rows = std::min(part.getRowsCount(), data_part.rows_count);
        if (selected_rows == 0)
            continue;

        /// Several requested subcolumns can share streams. Group them by their physical column so
        /// multiple subcolumns are never charged more than the complete physical column.
        UnorderedMapWithMemoryTracking<String, NameSet> requested_names_by_column;
        for (const auto & col_name : column_names)
        {
            const auto col = try_get_column_in_part(col_name);
            if (!col)
            {
                if (isTextIndexVirtualColumn(col_name))
                    return std::nullopt;
                if (virtuals.tryGet(col_name, VirtualsKind::Ephemeral, VirtualsMaterializationPlace::Reader))
                    continue;

                /// A column missing from the part is filled from its default. Defaults and mutation
                /// steps can make the reader fetch other physical columns, whose bytes are unknown
                /// here because the dependency set is built later for each read task, so do not cap
                /// in that case. A default that reads nothing costs nothing, and the estimate over
                /// the remaining columns stays valid.
                NameSet visited;
                if (missingColumnReadsPhysicalColumns(col_name, storage_snapshot, storage_options, try_get_column_in_part, share_nested, visited))
                    return std::nullopt;
                continue;
            }

            /// Per-column sizes are stored for the whole part, so they can only be scaled down for a
            /// partial read when the size really is proportional to the number of rows.
            if (selected_rows < data_part.rows_count && !canScaleSizeBySelectedRows(*col->type))
                return std::nullopt;

            /// `col->name` rather than `col_name`: the per-column sizes below are keyed by the name
            /// the part was written with, which differs for a not-yet-applied rename.
            requested_names_by_column[col->getNameInStorage()].emplace(col->name);
        }

        /// Virtual-only reads inject the smallest physical column to determine the number of rows.
        if (requested_names_by_column.empty())
        {
            auto options = GetColumnsOptions(GetColumnsOptions::AllPhysical)
                .withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::Reader);
            NamesAndTypesList available_columns;
            for (const auto & column : data_part.getColumns())
                if (storage_snapshot->tryGetColumn(options, column.name))
                    available_columns.push_back(column);

            if (available_columns.empty())
                available_columns = data_part.getColumns();

            const auto physical_name = data_part.getColumnNameWithMinimumCompressedSize(available_columns);

            /// The injected column is charged like a requested one, so it has to pass the same
            /// scaling check. The smallest column of a part can well be a `String` or a
            /// `LowCardinality`, whose whole-part size is not proportional to the selected rows.
            const auto injected_col = data_part.tryGetColumn(physical_name);
            if (selected_rows < data_part.rows_count
                && (!injected_col || !canScaleSizeBySelectedRows(*injected_col->type)))
                return std::nullopt;

            requested_names_by_column[physical_name].emplace(physical_name);
        }

        size_t part_bytes = 0;
        bool part_bytes_known = true;

        for (const auto & [physical_name, requested_names] : requested_names_by_column)
        {
            size_t col_bytes = 0;
            if (requested_names.size() == 1)
            {
                const auto & requested_name = *requested_names.begin();
                const auto col = data_part.tryGetColumn(requested_name);
                if (col && col->isSubcolumn() && use_subcolumn_sizes)
                    col_bytes = size_of(data_part.getSubcolumnSize(requested_name));
            }

            /// Multiple subcolumns may overlap in streams. The complete physical column is a safe
            /// upper bound that counts every shared stream exactly once.
            if (col_bytes == 0)
            {
                /// If subcolumn pricing is unavailable, the fallback below charges the complete
                /// physical column. Its type, rather than the requested subcolumn type, determines
                /// whether the whole-part size can be scaled by the selected rows.
                const auto physical_col = data_part.tryGetColumn(physical_name);
                if (selected_rows < data_part.rows_count
                    && (!physical_col || !canScaleSizeBySelectedRows(*physical_col->type)))
                    return std::nullopt;

                col_bytes = size_of(data_part.getColumnSize(physical_name));
            }

            if (col_bytes == 0)
            {
                /// Compact parts do not track per-column sizes, so `getColumnSize` yields 0 there.
                /// Fall back to the whole part rather than silently under-counting this column.
                part_bytes_known = false;
                break;
            }

            if (__builtin_add_overflow(part_bytes, col_bytes, &part_bytes))
            {
                part_bytes = std::numeric_limits<size_t>::max();
                break;
            }
        }

        if (!part_bytes_known)
        {
            /// Compact parts only expose the size of the shared data file. Scaling that size by rows
            /// is not conservative when variable-size data is distributed unevenly between granules.
            if (selected_rows < data_part.rows_count)
                return std::nullopt;

            part_bytes = size_of(data_part.getTotalColumnsSize());
        }

        const auto selected_bytes_wide
            = (static_cast<UInt128>(part_bytes) * selected_rows + data_part.rows_count - 1) / data_part.rows_count;
        const size_t selected_bytes = selected_bytes_wide > std::numeric_limits<size_t>::max()
            ? std::numeric_limits<size_t>::max()
            : static_cast<size_t>(selected_bytes_wide);

        if (__builtin_add_overflow(total_bytes, selected_bytes, &total_bytes))
            return std::numeric_limits<size_t>::max();
    }

    return total_bytes;
}

/// Cap the number of read streams based on the estimated size of the data being read.
///
/// The mark-based stream reduction uses index_granularity_bytes (e.g. 10 MB) as a proxy for bytes
/// per mark. For narrow columns (e.g. UInt16 where each mark is ~16 KB uncompressed), this
/// overestimates by hundreds of times and creates far too many streams. Each stream spawns a full
/// pipeline processor chain
/// whose overhead (thread scheduling, graph traversal, aggregate state init/merge) grows superlinearly
/// with stream count.
///
/// Cost model: T(N) = W/N + F + V·N, where W = useful work, F = fixed overhead, V = per-stream
/// variable cost. Optimal N = sqrt(W/V). Expressing in bytes: W = total_bytes / throughput, and
/// C = throughput · V is the byte-equivalent per-stream overhead cost, giving:
///     optimal_N = sqrt(total_bytes / C)
/// The setting merge_tree_min_bytes_per_read_stream provides C (default 64 KB, 0 disables).
///
/// Never reduce below this many streams: the per-stream overhead only dominates once the pipeline is
/// wide, so capping a narrow pipeline changes its shape without winning anything.
static constexpr size_t MIN_STREAMS_TO_CAP_BY_READ_BYTES = 16;

static void capStreamsByEstimatedReadBytes(
    size_t & num_streams,
    size_t total_bytes,
    const Settings & settings,
    LoggerPtr log)
{
    const size_t overhead_cost_bytes = settings[Setting::merge_tree_min_bytes_per_read_stream];
    if (overhead_cost_bytes == 0)
        return;

    if (total_bytes == 0)
        return;

    /// Round up: truncating sqrt(3.99) to 1 would halve the streams for a rounding artefact.
    const size_t max_streams_by_volume = std::max<size_t>(
        1, static_cast<size_t>(std::ceil(std::sqrt(static_cast<double>(total_bytes) / static_cast<double>(overhead_cost_bytes)))));

    /// The stream count also sets the width of everything downstream of the read - PREWHERE,
    /// expression evaluation and aggregation - but the estimate above only measures how many bytes
    /// are read, not how much CPU work each of those bytes costs. A CPU-bound query over a small
    /// column (several hash functions per row, or a high-cardinality `GROUP BY`) would lose most of
    /// its parallelism to a cap derived purely from data volume. Two lower bounds keep that bounded:
    ///
    /// - a fixed fraction of the requested streams, so the worst case for such a query stays
    ///   bounded no matter how wide the pipeline is;
    /// - an absolute floor, because the per-stream overhead this cap removes only dominates once the
    ///   pipeline is wide. Below the floor there is nothing to win, while narrowing the read to a
    ///   single stream would change the shape of the whole pipeline (a one-stream read is planned as
    ///   a concatenation read in order rather than a thread pool), which is a large behaviour change
    ///   to make for no gain.
    const size_t min_streams = std::max<size_t>(MIN_STREAMS_TO_CAP_BY_READ_BYTES, num_streams / 4);
    const size_t capped_num_streams = std::max(max_streams_by_volume, min_streams);

    if (capped_num_streams < num_streams)
    {
        LOG_DEBUG(log, "Reducing num_streams from {} to {} (estimated_read_bytes={}, overhead_cost={}, by_volume={})",
            num_streams, capped_num_streams, total_bytes, overhead_cost_bytes, max_streams_by_volume);
        num_streams = capped_num_streams;
    }
}

static void capStreamsByReadBytes(
    size_t & num_streams,
    const RangesInDataParts & parts_with_ranges,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot,
    const ContextPtr & context,
    const Settings & settings,
    LoggerPtr log)
{
    const auto estimated_read_bytes = estimateReadBytes(
        parts_with_ranges, column_names, storage_snapshot, mutations_snapshot, context, settings, ReadBytesKind::Uncompressed);
    if (!estimated_read_bytes)
        return;

    capStreamsByEstimatedReadBytes(
        num_streams,
        *estimated_read_bytes,
        settings,
        log);
}

static bool readsDistinctJSONPathsSubcolumn(const Names & column_names)
{
    const String suffix = String(".") + DataTypeObject::SPECIAL_SUBCOLUMN_NAME_FOR_DISTINCT_PATHS_CALCULATION;
    return std::ranges::any_of(column_names, [&](const String & name) { return name.ends_with(suffix); });
}

Pipe ReadFromMergeTree::spreadMarkRangesAmongStreams(
    RangesInDataParts && parts_with_ranges,
    const MergeTreeIndexBuildContextPtr & index_build_context,
    size_t num_streams,
    const Names & column_names)
{
    const auto & settings = context->getSettingsRef();

    LOG_TRACE(log, "Spreading mark ranges among streams (default reading)");

    PartRangesReadInfo info(parts_with_ranges, settings, *data_settings);
    Names tmp_column_names(column_names.begin(), column_names.end());

    if (0 == info.sum_marks)
        return {};

    /// The size of the tasks at the end of the read, or zero when the end of the read is cut like the rest.
    size_t min_marks_per_task_at_read_end = 0;

    if (num_streams > 1)
    {
        const size_t initial_num_streams = num_streams;

        /// Reduce the number of num_streams if the data is small.
        /// The comparison is done with a division rather than with `num_streams * info.min_marks_for_concurrent_read`,
        /// because `num_streams` is derived from `max_streams_to_max_threads_ratio`, which is a `Float64` setting,
        /// and the product can overflow. `info.min_marks_for_concurrent_read` is always at least one.
        if (info.sum_marks / info.min_marks_for_concurrent_read < num_streams && parts_with_ranges.size() < num_streams)
        {
            /*
            If the data is fragmented, then allocate the size of parts to num_streams. If the data is not fragmented, besides the sum_marks and
            min_marks_for_concurrent_read, involve the system cores to get the num_streams. Increase the num_streams and decrease the min_marks_for_concurrent_read
            if the data is small but system has plentiful cores. It helps to improve the parallel performance of `MergeTreeRead` significantly.
            Make sure the new num_streams `num_streams * increase_num_streams_ratio` will not exceed the previous calculated prev_num_streams.
            The new info.min_marks_for_concurrent_read `info.min_marks_for_concurrent_read / increase_num_streams_ratio` should be larger than 8.
            https://github.com/ClickHouse/ClickHouse/pull/53867
            */
            /// The ceiling division is written without `sum_marks + min_marks_for_concurrent_read - 1`,
            /// which overflows for huge `merge_tree_min_read_task_size`.
            if (info.sum_marks / info.min_marks_for_concurrent_read + (info.sum_marks % info.min_marks_for_concurrent_read != 0) > parts_with_ranges.size())
            {
                const size_t prev_num_streams = num_streams;
                num_streams = info.sum_marks / info.min_marks_for_concurrent_read + (info.sum_marks % info.min_marks_for_concurrent_read != 0);
                const size_t increase_num_streams_ratio = std::min(prev_num_streams / num_streams, info.min_marks_for_concurrent_read / 8);
                if (increase_num_streams_ratio > 1)
                {
                    num_streams = num_streams * increase_num_streams_ratio;
                    info.min_marks_for_concurrent_read = (info.sum_marks + num_streams - 1) / num_streams;
                }
            }
            else
                num_streams = parts_with_ranges.size();
        }

        const bool is_local_unordered_read
            = !is_parallel_reading_from_replicas && !isQueryWithFinal() && !checkAnyPartOnRemoteFS(parts_with_ranges);

        /// Only the plain read pool cuts tasks of exactly `info.min_marks_for_concurrent_read` marks
        /// (adaptive granularity, local prefetched pool not allowed), so only its task size is lowered.
        const bool pool_cuts_tasks_of_exact_size = is_local_unordered_read && data.canUseAdaptiveGranularity()
            && !settings[Setting::allow_prefetched_read_pool_for_local_filesystem];

        /// Returns the task size that cuts the share of each of `streams` streams into `tasks_per_stream`
        /// tasks. It only lowers the current task size, and not below `merge_tree_min_read_task_size`.
        const auto task_marks_for_share = [&](size_t streams, size_t tasks_per_stream)
        {
            const size_t min_task_marks = settings[Setting::merge_tree_min_read_task_size];
            return std::min(
                info.min_marks_for_concurrent_read, std::max(info.sum_marks / streams / tasks_per_stream, min_task_marks));
        };

        /// If the reduction above left some streams without a task, use smaller tasks, not below
        /// `merge_tree_min_read_task_size`. A single stream stays one (it reads in order). With the columns
        /// cache, the pool does not align tasks to the stripes of the cache when a stripe exceeds the share
        /// of a stream, so the small tasks stay small.
        if (allow_spreading_small_read && pool_cuts_tasks_of_exact_size
            && requested_num_streams <= MIN_STREAMS_TO_CAP_BY_READ_BYTES && num_streams > 1 && num_streams < initial_num_streams)
        {
            static constexpr size_t tasks_per_stream = 3;
            const size_t task_marks = task_marks_for_share(initial_num_streams, tasks_per_stream);
            size_t tasks = 0;
            for (const size_t part_marks : info.sum_marks_in_parts)
                tasks += std::max<size_t>(1, part_marks / task_marks);
            if (std::min(tasks, initial_num_streams) > num_streams)
            {
                num_streams = std::min(tasks, initial_num_streams);
                info.min_marks_for_concurrent_read = task_marks;
            }
        }

        /// The per-stream cost the cap trades against was measured for local reads. Remote reads
        /// have their own latency and prefetch tradeoffs, and they already get separate
        /// `..._for_remote_filesystem` concurrency thresholds above, so leave them alone.
        if (is_local_unordered_read
            && settings[Setting::merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability] == 0)
            capStreamsByReadBytes(
                num_streams, parts_with_ranges, column_names, storage_snapshot, mutations_snapshot, context, settings, log);

        /// The number of streams is final here, which fixes the share of the marks that a stream gets. A
        /// stream that has read its share takes tasks from the shares of other streams, one task at a time,
        /// so the last streams of a read work alone for up to one task each. The pool therefore cuts the end
        /// of the read (see `MergeTreeReadPool::adjustTaskSizeToReadEnd`) into smaller tasks, of
        /// 1/`merge_tree_read_end_tasks_per_stream` of a share, unless that needs tasks below
        /// `merge_tree_min_read_task_size`; 0 cuts the end like the rest of the read. The default of 32 keeps
        /// that time at about 3% of a share. For example, 192 streams over 12,288 marks have 64 marks each:
        /// the default task is 24 marks, and the tasks at the end of the read are the smallest task of 8
        /// marks. 16 streams have 768 marks each, which is 32 default tasks, so all their tasks are default
        /// ones.
        const size_t read_end_tasks_per_stream = settings[Setting::merge_tree_read_end_tasks_per_stream];
        if (pool_cuts_tasks_of_exact_size && num_streams > 1 && read_end_tasks_per_stream)
        {
            const size_t task_marks = task_marks_for_share(num_streams, read_end_tasks_per_stream);
            if (task_marks < info.min_marks_for_concurrent_read)
                min_marks_per_task_at_read_end = task_marks;
        }
    }

    auto read_type = is_parallel_reading_from_replicas ? ReadType::ParallelReplicas : ReadType::Default;

    double read_split_ranges_into_intersecting_and_non_intersecting_injection_probability
        = static_cast<double>(settings[Setting::merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability]);
    std::bernoulli_distribution fault(read_split_ranges_into_intersecting_and_non_intersecting_injection_probability);

    if (read_type != ReadType::ParallelReplicas &&
        num_streams > 1 &&
        read_split_ranges_into_intersecting_and_non_intersecting_injection_probability > 0.0 &&
        fault(thread_local_rng) &&
        !isQueryWithFinal() &&
        !hasPartsWithPreviousSortingKey() && /// the parts cannot be compared by their primary index
        data.merging_params.is_deleted_column.empty() &&
        !query_info.row_level_filter &&
        !query_info.prewhere_info &&
        !reader_settings.use_query_condition_cache && /// the query condition cache produces incorrect results with intersecting ranges
        !isVectorColumnReplaced() && /// Vector search optimization needs ranges & offsets to be stable
        !readsDistinctJSONPathsSubcolumn(column_names)) /// its paths are in the first row of a block, which the layer filter can drop
    {
        NameSet column_names_set(column_names.begin(), column_names.end());
        Names in_order_column_names_to_read(column_names);

        /// Add columns needed to calculate the sorting expression
        for (const auto & column_name : storage_snapshot->metadata->getColumnsRequiredForSortingKey())
        {
            if (column_names_set.contains(column_name))
                continue;

            in_order_column_names_to_read.push_back(column_name);
            column_names_set.insert(column_name);
        }

        auto in_order_reading_step_getter = [this, &index_build_context, &in_order_column_names_to_read, &info](auto parts)
        {
            return this->read(
                std::move(parts),
                index_build_context,
                in_order_column_names_to_read,
                ReadType::InOrder,
                1 /* num_streams */,
                0 /* min_marks_for_concurrent_read */,
                info.use_uncompressed_cache);
        };

        auto sorting_expr = storage_snapshot->metadata->getSortingKey().expression;

        SplitPartsWithRangesByPrimaryKeyResult split_ranges_result = splitPartsWithRangesByPrimaryKey(
            storage_snapshot->metadata->getPrimaryKey(),
            storage_snapshot->metadata->getSortingKey(),
            std::move(sorting_expr),
            std::move(parts_with_ranges),
            num_streams,
            context,
            std::move(in_order_reading_step_getter),
            true /*split_parts_ranges_into_intersecting_and_non_intersecting_final*/,
            true /*split_intersecting_parts_ranges_into_layers*/);

        auto merging_pipes = std::move(split_ranges_result.merging_pipes);
        auto non_intersecting_parts_ranges_read_pipe = read(
            std::move(split_ranges_result.non_intersecting_parts_ranges),
            index_build_context,
            tmp_column_names,
            read_type,
            num_streams,
            info.min_marks_for_concurrent_read,
            info.use_uncompressed_cache,
            min_marks_per_task_at_read_end);

        if (merging_pipes.empty())
            return non_intersecting_parts_ranges_read_pipe;

        Pipes pipes;
        pipes.resize(2);
        pipes[0] = Pipe::unitePipes(std::move(merging_pipes));
        pipes[1] = std::move(non_intersecting_parts_ranges_read_pipe);

        auto conversion_action = ActionsDAG::makeConvertingActions(
            pipes[0].getHeader().getColumnsWithTypeAndName(),
            pipes[1].getHeader().getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Name,
            context);
        auto converting_expr = std::make_shared<ExpressionActions>(std::move(conversion_action));
        pipes[0].addSimpleTransform(
            [converting_expr](const SharedHeader & header)
            {
                return std::make_shared<ExpressionTransform>(header, converting_expr);
            });
        return Pipe::unitePipes(std::move(pipes));
    }

    return read(std::move(parts_with_ranges),
        index_build_context,
        tmp_column_names,
        read_type,
        num_streams,
        info.min_marks_for_concurrent_read,
        info.use_uncompressed_cache,
        min_marks_per_task_at_read_end);
}

static ActionsDAG createProjection(const Block & header)
{
    return ActionsDAG(header.getNamesAndTypesList());
}

/// Split ranges into smaller ones to avoid reading much data with the first blocks.
/// In the direct reading order only the first few ranges are split (the reading may stop early because of LIMIT).
/// In the reverse reading order all ranges are split, because a whole range has to be kept in memory to reverse it.
static MarkRanges splitRangesToAvoidLargeReads(const MarkRanges & ranges, int direction, size_t rows_granularity, size_t max_block_size)
{
    MarkRanges new_ranges;
    const size_t max_marks_in_range = max_block_size / rows_granularity + (max_block_size % rows_granularity != 0);
    size_t marks_in_range = 1;

    if (direction == 1)
    {
        /// Split first few ranges to avoid reading much data.
        bool split = false;
        for (auto range : ranges)
        {
            while (!split && range.begin + marks_in_range < range.end)
            {
                new_ranges.emplace_back(range.begin, range.begin + marks_in_range);
                range.begin += marks_in_range;
                marks_in_range *= 2;

                if (marks_in_range > max_marks_in_range)
                    split = true;
            }
            new_ranges.emplace_back(range.begin, range.end);
        }
    }
    else
    {
        /// Split all ranges to avoid reading much data, because we have to
        ///  store whole range in memory to reverse it.
        for (auto it = ranges.rbegin(); it != ranges.rend(); ++it)
        {
            auto range = *it;
            while (range.begin + marks_in_range < range.end)
            {
                new_ranges.emplace_front(range.end - marks_in_range, range.end);
                range.end -= marks_in_range;
                marks_in_range = std::min(marks_in_range * 2, max_marks_in_range);
            }
            new_ranges.emplace_front(range.begin, range.end);
        }
    }

    return new_ranges;
}

Pipe ReadFromMergeTree::spreadMarkRangesAmongStreamsWithOrder(
    RangesInDataParts && parts_with_ranges,
    const MergeTreeIndexBuildContextPtr & index_build_context,
    size_t num_streams,
    const Names & column_names,
    std::optional<ActionsDAG> & out_projection,
    const InputOrderInfoPtr & input_order_info)
{
    const auto & settings = context->getSettingsRef();

    LOG_TRACE(log, "Spreading ranges among streams with order");

    /// A read in the order of the sorting key is not requested when some parts are not sorted by the columns of the key
    /// that the read uses, unless the read is coordinated with other replicas (see `requestReadingInOrder`) or the order
    /// was set without that request (the old analyzer, the `Merge` table engine). The rows of such parts are sorted in `readInOrder`.
    const size_t sorted_prefix_size = getSortedPrefixSizeOfSortingKeyOf(parts_with_ranges, storage_snapshot->metadata);
    const bool some_parts_need_sorting = sorted_prefix_size < input_order_info->used_prefix_of_sorting_key_size;
    const InputOrderInfoPtr order_for_parts_with_previous_sorting_key = some_parts_need_sorting ? input_order_info : nullptr;

    PartRangesReadInfo info(parts_with_ranges, settings, *data_settings);

    Pipes res;

    if (info.sum_marks == 0)
        return {};

    /// PREWHERE actions can remove some input columns (which are needed only for prewhere condition).
    /// In case of read-in-order, PREWHERE is executed before sorting. But removed columns could be needed for sorting key.
    /// To fix this, we prohibit removing any input in prewhere actions. Instead, projection actions will be added after sorting.
    /// See 02354_read_in_order_prewhere.sql as an example.
    bool have_input_columns_removed_after_prewhere = false;
    if (query_info.prewhere_info || query_info.row_level_filter)
    {
        NameSet sorting_columns;
        for (const auto & column : storage_snapshot->metadata->getSortingKey().expression->getRequiredColumnsWithTypes())
            sorting_columns.insert(column.name);

        have_input_columns_removed_after_prewhere = restorePrewhereInputs(query_info.row_level_filter.get(), query_info.prewhere_info.get(), sorting_columns);
    }

    num_streams = numStreamsForReadInOrder(num_streams, info, parts_with_ranges.size());

    bool need_preliminary_merge = (parts_with_ranges.size() > settings[Setting::read_in_order_two_level_merge_threshold]);

    /// Preliminary MergingSortedTransform consumes virtual row, so it won't reach downstream sorting and optimization won't work.
    if (emitsVirtualRowPerBlock())
        need_preliminary_merge = false;

    const auto read_type = input_order_info->direction == 1 ? ReadType::InOrder : ReadType::InReverseOrder;

    const size_t total_query_nodes = is_parallel_reading_from_replicas ? getReplicasCountForParallelReading() : 1;

    PoolSettings pool_settings{
        .threads = num_streams,
        .sum_marks = parts_with_ranges.getMarksCountAllParts(),
        .min_marks_for_concurrent_read = info.min_marks_for_concurrent_read,
        .preferred_block_size_bytes = settings[Setting::preferred_block_size_bytes],
        .use_uncompressed_cache = info.use_uncompressed_cache,
        .use_columns_cache = info.use_columns_cache,
        .total_query_nodes = total_query_nodes,
    };

    if (is_parallel_reading_from_replicas)
        boundTaskSizeForParallelReplicas(pool_settings, settings);

    const bool is_local_plan_initiator = isParallelReplicasLocalPlanForInitiator();
    /// Split-stream topology requires both sides to speak the announcement-response protocol so
    /// each `#split_i` pool can ask the initiator "which parts does this stream own?". An older
    /// initiator (parallel-replicas protocol < `DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_ANNOUNCEMENT_RESPONSE`)
    /// has no concept of `#split_i` streams — it either errors out on the extra announcements
    /// (e.g. 25.x raises "more initial requests than there are replicas") or silently registers
    /// each split as its own full-table stream and the follower amplifies reads `~num_streams`×.
    /// When the upstream can't speak the response protocol, fall through to the legacy
    /// single-pool branch below — every parallel-replicas-aware server understands that shape.
    const bool upstream_supports_split_topology
        = context->getClientInfo().connection_parallel_replicas_protocol_version
        >= DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_ANNOUNCEMENT_RESPONSE;
    const bool is_local_plan_follower = isParallelReplicasLocalPlanForFollower() && upstream_supports_split_topology;
    /// Genuine range splitting runs only for the initiator and for purely-local reads.
    /// Followers use all parts for every split and only need `num_streams` as the split count,
    /// since the initiator is the authority on split topology.
    const bool need_split = is_local_plan_initiator || !is_parallel_reading_from_replicas;

    /// Only the local-plan follower path needs all parts replicated across per-split pools
    /// (each split reads from a copy and filters down to its assigned subset). The legacy
    /// single-pool path (`parallel_replicas_local_plan=0`) consumes `parts_with_ranges` exactly
    /// once with a `std::move`, so a separate copy would just be wasted work on the legacy
    /// in-order parallel-replica hot path.
    RangesInDataParts all_parts_for_replicas;
    if (is_local_plan_follower)
        all_parts_for_replicas = parts_with_ranges;

    VectorWithMemoryTracking<RangesInDataParts> split_parts_and_ranges;
    if (need_split)
    {
        const size_t min_marks_per_stream = (info.sum_marks - 1) / num_streams + 1;
        split_parts_and_ranges.reserve(num_streams);

        for (size_t i = 0; i < num_streams && !parts_with_ranges.empty(); ++i)
        {
            size_t need_marks = min_marks_per_stream;
            RangesInDataParts new_parts;

            /// Loop over parts.
            /// We will iteratively take part or some subrange of a part from the back
            ///  and assign a stream to read from it.
            while (need_marks > 0 && !parts_with_ranges.empty())
            {
                RangesInDataPart part = parts_with_ranges.back();
                parts_with_ranges.pop_back();
                size_t & marks_in_part = info.sum_marks_in_parts.back();

                /// We will not take too few rows from a part.
                if (marks_in_part >= info.min_marks_for_concurrent_read && need_marks < info.min_marks_for_concurrent_read)
                    need_marks = info.min_marks_for_concurrent_read;

                /// Do not leave too few rows in the part.
                if (marks_in_part > need_marks && marks_in_part - need_marks < info.min_marks_for_concurrent_read)
                    need_marks = marks_in_part;

                MarkRanges ranges_to_get_from_part;

                /// We take full part if it contains enough marks or
                /// if we know limit and part contains less than 'limit' rows.
                bool take_full_part = marks_in_part <= need_marks || (input_order_info->limit && input_order_info->limit < part.getRowsCount());

                /// We take the whole part if it is small enough.
                if (take_full_part)
                {
                    ranges_to_get_from_part = part.ranges;

                    need_marks -= std::min(need_marks, marks_in_part);
                    info.sum_marks_in_parts.pop_back();
                }
                else
                {
                    /// Loop through ranges in part. Take enough ranges to cover "need_marks".
                    while (need_marks > 0)
                    {
                        if (part.ranges.empty())
                            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected end of ranges while spreading marks among streams");

                        MarkRange & range = part.ranges.front();

                        const size_t marks_in_range = range.end - range.begin;
                        const size_t marks_to_get_from_range = std::min(marks_in_range, need_marks);

                        ranges_to_get_from_part.emplace_back(range.begin, range.begin + marks_to_get_from_range);
                        range.begin += marks_to_get_from_range;
                        marks_in_part -= marks_to_get_from_range;
                        need_marks -= marks_to_get_from_range;
                        if (range.begin == range.end)
                            part.ranges.pop_front();
                    }
                    parts_with_ranges.emplace_back(part);
                }

                ranges_to_get_from_part = splitRangesToAvoidLargeReads(
                    ranges_to_get_from_part,
                    input_order_info->direction,
                    (*data_settings)[MergeTreeSetting::index_granularity],
                    block_size.max_block_size_rows);
                new_parts.emplace_back(
                    part.data_part,
                    part.parent_part,
                    part.part_index_in_query,
                    part.part_starting_offset_in_query,
                    std::move(ranges_to_get_from_part),
                    part.read_hints);
            }

            split_parts_and_ranges.emplace_back(std::move(new_parts));
        }
    }

    Pipes pipes;
    /// Each split runs as an independent pool. If we pass the top-level `.threads = num_streams`
    /// to every pool, `min_marks_per_request = min_marks_per_task * threads` is inflated by
    /// num_splits-fold across all pools. Divide threads evenly across splits (rounded up).
    auto make_per_split_pool_settings = [&](size_t num_splits)
    {
        PoolSettings per_split = pool_settings;
        const size_t divisor = std::max<size_t>(num_splits, 1);
        per_split.threads = (pool_settings.threads + divisor - 1) / divisor;
        /// With the bounded task size the pool of a split also sizes its tasks by the marks of a split, as the pool of a
        /// read out of order does by the marks and the threads of the whole read (see `calculateMinMarksPerTask`).
        if (pool_settings.max_min_marks_per_task)
            per_split.sum_marks = std::max<size_t>(pool_settings.sum_marks / divisor, 1);
        return per_split;
    };

    if (is_local_plan_initiator)
    {
        /// Initiator with local plan: each split gets its own subset of parts (genuine splitting).
        const size_t num_splits = split_parts_and_ranges.size();
        const PoolSettings per_split_pool_settings = make_per_split_pool_settings(num_splits);
        for (size_t i = 0; i < num_splits; ++i)
        {
            pipes.emplace_back(readInOrder(
                std::move(split_parts_and_ranges[i]), index_build_context, column_names, per_split_pool_settings, read_type,
                input_order_info->limit, /*split_index=*/i, order_for_parts_with_previous_sorting_key));
        }
    }
    else if (is_local_plan_follower)
    {
        /// Non-initiator with local_plan=1: create `num_streams` pools, each over ALL local parts.
        /// The follower can't compute the initiator's authoritative split assignment, so it
        /// optimistically launches `num_streams` streams; the per-stream announcement response
        /// tells each pool which parts actually belong to its split (the rest are filtered out
        /// during source construction in `readInOrder`). Streams that own no parts on this
        /// follower produce empty pipes and are dropped by the `erase_if` below.
        const size_t num_splits = num_streams;
        const PoolSettings per_split_pool_settings = make_per_split_pool_settings(num_splits);
        for (size_t i = 0; i < num_splits; ++i)
        {
            pipes.emplace_back(readInOrder(
                RangesInDataParts(all_parts_for_replicas), index_build_context, column_names, per_split_pool_settings, read_type,
                input_order_info->limit, /*split_index=*/i, order_for_parts_with_previous_sorting_key));
        }
    }
    else if (is_parallel_reading_from_replicas)
    {
        /// parallel_replicas_local_plan=0: old behavior, single pool with all parts. We never
        /// took the local-plan-follower branch above, so `parts_with_ranges` is still intact —
        /// move it directly into the only pool that will consume it (no copy needed).
        pipes.emplace_back(readInOrder(
            std::move(parts_with_ranges), index_build_context, column_names, pool_settings, read_type,
            input_order_info->limit, /*split_index=*/std::nullopt, order_for_parts_with_previous_sorting_key));
    }
    else /* local reading case */
    {
        /// Preserve master behaviour: every split gets the unmodified `pool_settings` (with
        /// `.threads = num_streams`). The per-split divider only exists to keep the new
        /// parallel-replicas split topology from inflating `min_marks_per_request` across the
        /// per-split pools — local reads have no such concern.
        for (auto && item : split_parts_and_ranges)
        {
            pipes.emplace_back(readInOrder(
                std::move(item), index_build_context, column_names, pool_settings, read_type, input_order_info->limit,
                /*split_index=*/std::nullopt, order_for_parts_with_previous_sorting_key));
        }
    }

    std::erase_if(pipes, [](const Pipe & p) { return p.empty(); });

    Block pipe_header;
    if (!pipes.empty())
        pipe_header = pipes.front().getHeader();

    if (need_preliminary_merge || output_each_partition_through_separate_port)
    {
        size_t prefix_size = input_order_info->used_prefix_of_sorting_key_size;
        auto sorting_key_expr = getSortingKeyPrefixExpression(storage_snapshot->metadata, prefix_size);
        const auto & sorting_columns = storage_snapshot->metadata->getSortingKey().column_names;
        std::vector<bool> reverse_flags = storage_snapshot->metadata->getSortingKeyReverseFlags(); // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `KeyDescription::reverse_flags` is std::vector

        SortDescription sort_description;
        sort_description.compile_sort_description = settings[Setting::compile_sort_description];
        sort_description.min_count_to_compile_sort_description = settings[Setting::min_count_to_compile_sort_description];

        sort_description.reserve(prefix_size);
        for (size_t i = 0; i < prefix_size; ++i)
        {
            if (!reverse_flags.empty() && reverse_flags[i])
                sort_description.emplace_back(sorting_columns[i], input_order_info->direction * -1);
            else
                sort_description.emplace_back(sorting_columns[i], input_order_info->direction);
        }

        auto merge_streams = [&](Pipe & pipe)
        {
            pipe.addSimpleTransform([sorting_key_expr](const SharedHeader & header)
                                    { return std::make_shared<ExpressionTransform>(header, sorting_key_expr); });

            if (pipe.numOutputPorts() > 1)
            {
                auto transform = std::make_shared<MergingSortedTransform>(
                    pipe.getSharedHeader(),
                    pipe.numOutputPorts(),
                    bindSortDescription(sort_description, pipe.getHeader()),
                    block_size.max_block_size_rows,
                    /*max_block_size_bytes=*/0,
                    /*max_dynamic_subcolumns=*/ std::nullopt,
                    SortingQueueStrategy::Batch,
                    /*limit=*/ 0,
                    /*always_read_till_end=*/ false,
                    /*out_row_sources_buf=*/ nullptr,
                    /*use_average_block_sizes=*/ false,
                    /*apply_virtual_row_conversions*/ false);

                pipe.addTransform(std::move(transform));
            }
        };

        if (!pipes.empty() && output_each_partition_through_separate_port)
        {
            /// In contrast with usual aggregation in order that allocates separate AggregatingTransform for each data part,
            /// aggregation of partitioned data uses the same AggregatingTransform for all parts of the same partition.
            /// Thus we need to merge all partition parts into a single sorted stream.
            Pipe pipe = Pipe::unitePipes(std::move(pipes));
            merge_streams(pipe);
            return pipe;
        }

        for (auto & pipe : pipes)
            merge_streams(pipe);
    }

    if (!pipes.empty() && (need_preliminary_merge || have_input_columns_removed_after_prewhere))
        /// Drop temporary columns, added by 'sorting_key_prefix_expr'
        out_projection = createProjection(pipe_header);

    return Pipe::unitePipes(std::move(pipes));
}

/// Columns the merging transform reads besides the sorting key.
static Names getMergingParamsColumns(const MergeTreeData::MergingParams & merging_params)
{
    Names columns;
    for (const auto & name :
         {merging_params.is_deleted_column,
          merging_params.sign_column,
          merging_params.version_column,
          merging_params.graphite_params.path_column_name,
          merging_params.graphite_params.time_column_name,
          merging_params.graphite_params.version_column_name,
          merging_params.graphite_params.value_column_name})
    {
        if (!name.empty())
            columns.push_back(name);
    }
    return columns;
}

/// Returns the list of column names required for the transforms in addMergingFinal
static NameSet getColumnsRequiredForMergingFinal(
    const SortDescription & sort_description, const StorageMetadataPtr & metadata_snapshot, const MergeTreeData::MergingParams & merging_params)
{
    NameSet required_columns = sort_description | std::views::transform([](const SortColumnDescription & desc) { return desc.column_name; })
        | std::ranges::to<NameSet>();
    /// The merge always orders by the physical sorting key, so those columns must be read even when
    /// they are not in the query output (e.g. a sorting-key column moved to PREWHERE and pruned from
    /// the output header would otherwise be dropped, leaving the merge without its key column).
    for (const auto & column : metadata_snapshot->getColumnsRequiredForFinal())
        required_columns.insert(column);
    for (const auto & column : getMergingParamsColumns(merging_params))
        required_columns.insert(column);
    return required_columns;
}

static bool isPartitionKeyDeterminedByPrimaryKey(const MergeTreeData & data, const StorageInMemoryMetadata & metadata)
{
    /// Graphite rolls up rows with different values of the time column, so the primary key is not its merge key.
    if (data.merging_params.mode == MergeTreeData::MergingParams::Graphite)
        return false;

    if (!metadata.hasPrimaryKey() || !metadata.hasPartitionKey())
        return false;

    /** To avoid merging parts across partitions we want result of partition key expression for
      * rows with same primary key to be the same.
      *
      * If partition key expression is deterministic, and contains only columns that are included
      * in primary key, then for same primary key column values, result of partition key expression
      * will be the same.
      */
    const auto & partition_key_expression = metadata.getPartitionKey().expression;
    if (partition_key_expression->getActionsDAG().hasNonDeterministic())
        return false;

    const auto & primary_key_columns = metadata.getPrimaryKey().column_names;
    NameSet primary_key_columns_set(primary_key_columns.begin(), primary_key_columns.end());

    /** The proof above equates "same primary key column values" with "one logical key for the FINAL
      * merge", but the merge comparator is coarser than value identity for floating-point columns:
      * `-0.0` compares equal to `0.0`, and every `NaN` bit pattern compares equal to every other. A
      * partition expression can tell exactly those values apart - `toString(f)` maps `-0.0` and `0.0`
      * to `'-0'` and `'0'`, `reinterpretAsUInt64(f)` separates `NaN` payloads - so rows the comparator
      * treats as one key land in different partitions, and skipping the cross-partition merge would
      * return both of them.
      */
    for (const auto & required_column : partition_key_expression->getRequiredColumnsWithTypes())
    {
        if (!primary_key_columns_set.contains(required_column.name))
            return false;

        if (anyInTypeTree(*required_column.type, [](const IDataType & type) { return isFloat(type); }))
            return false;
    }

    /// likewise every NULL is one key, but `assumeNotNull` puts each into the partition of the value stored under it
    return !QueryPlanOptimizations::dagReadsUnspecifiedValueUnderNull(partition_key_expression->getActionsDAG());
}

bool ReadFromMergeTree::doNotMergePartsAcrossPartitionsFinal() const
{
    const auto & settings = context->getSettingsRef();

    /// If setting do_not_merge_across_partitions_select_final is set always prefer it
    if (settings[Setting::do_not_merge_across_partitions_select_final])
        return true;
    /// If automatic decision is disabled, should return false straight away
    else if (!settings[Setting::enable_automatic_decision_for_merging_across_partitions_for_final])
        return false;

    return isPartitionKeyDeterminedByPrimaryKey(data, *storage_snapshot->metadata);
}

static bool expandSkipIndexGranulesWithinPartition(const MergeTreeData & data, const StorageInMemoryMetadata & metadata)
{
    /// Other engines combine rows in `FINAL`, so a partition can return a matching row built from rows the skip index rejected.
    switch (data.merging_params.mode)
    {
        case MergeTreeData::MergingParams::Replacing:
        case MergeTreeData::MergingParams::Collapsing:
        case MergeTreeData::MergingParams::VersionedCollapsing:
            /// Not the settings-based rule: lazy `FINAL` deduplicates across partitions even with `do_not_merge_across_partitions_select_final`.
            return isPartitionKeyDeterminedByPrimaryKey(data, metadata);
        case MergeTreeData::MergingParams::Ordinary:
        case MergeTreeData::MergingParams::Summing:
        case MergeTreeData::MergingParams::Aggregating:
        case MergeTreeData::MergingParams::Coalescing:
        case MergeTreeData::MergingParams::Graphite:
            return false;
    }
}

std::optional<FilterDAGInfo> ReadFromMergeTree::getSamplingFilter() const
{
    const auto & sampling = getAnalysisResult().sampling;
    if (!sampling.use_sampling)
        return {};
    return FilterDAGInfo{sampling.filter_expression->clone(), sampling.filter_function->getColumnName(), /*do_remove_column=*/false};
}

Pipe ReadFromMergeTree::readNonIntersectingWithEngineFilter(
    RangesInDataParts && parts,
    const MergeTreeIndexBuildContextPtr & index_build_context,
    size_t num_streams,
    const Names & origin_column_names)
{
    return readNonIntersectingFinalWithEngineFilter(
        data.merging_params, origin_column_names, context,
        [&](const Names & columns)
        { return spreadMarkRangesAmongStreams(std::move(parts), index_build_context, num_streams, columns); });
}

Pipe ReadFromMergeTree::spreadMarkRangesAmongStreamsFinal(
    RangesInDataParts && parts_with_ranges,
    const MergeTreeIndexBuildContextPtr & index_build_context,
    size_t num_streams,
    const Names & origin_column_names,
    const Names & column_names,
    std::optional<ActionsDAG> & out_projection)
{
    const size_t total_marks_to_read = parts_with_ranges.getMarksCountAllParts();
    if (total_marks_to_read == 0)
        return {};

    const auto & settings = context->getSettingsRef();
    PartRangesReadInfo info(parts_with_ranges, settings, *data_settings);

    chassert(num_streams == requested_num_streams);
    num_streams = std::min<size_t>(num_streams, settings[Setting::max_final_threads]);

    /// The read-in-order optimization may request reading in the reverse order (see `requestReadingInOrder`).
    const bool read_in_reverse = reader_settings.read_in_order && query_info.input_order_info && query_info.input_order_info->direction < 0;
    const auto read_type = read_in_reverse ? ReadType::InReverseOrder : ReadType::InOrder;

    /// A virtual row after each `FINAL` merge announces the key its layer starts from, so the merge downstream
    /// defers the merge and the reading of its parts. Only when a step requested reading in order: the parts
    /// of a `FINAL` read are in order for its merges anyway, but without the request nothing downstream
    /// consumes virtual rows, and vertical `FINAL` may be on.
    const bool use_virtual_row = virtual_row_conversion && reader_settings.read_in_order;
    const Block virtual_row_header = use_virtual_row ? makeVirtualRowHeader() : Block{};
    const auto reverse_flags = storage_snapshot->metadata->getSortingKeyReverseFlags();

    /// A whole range has to be kept in memory to read it in the reverse order, so split ranges into smaller ones.
    auto split_ranges_for_reverse_read = [this](RangesInDataParts parts)
    {
        for (auto & part : parts)
            part.ranges = splitRangesToAvoidLargeReads(
                part.ranges, -1, (*data_settings)[MergeTreeSetting::index_granularity], block_size.max_block_size_rows);
        return parts;
    };

    /// If do_not_merge_across_partitions_select_final is true than we won't merge parts from different partitions.
    /// We have all parts in parts vector, where parts with same partition are nearby.
    /// So we will store iterators pointed to the beginning of each partition range (and parts.end()),
    /// then we will create a pipe for each partition that will run selecting processor and merging processor
    /// for the parts with this partition. In the end we will unite all the pipes.
    VectorWithMemoryTracking<RangesInDataParts::iterator> parts_to_merge_ranges;
    auto it = parts_with_ranges.begin();
    parts_to_merge_ranges.push_back(it);

    bool do_not_merge_across_partitions_select_final = doNotMergePartsAcrossPartitionsFinal();
    /// Graphite rolls up across time values and merged parts roll up further as they age: every row needs the rollup.
    const bool is_graphite = data.merging_params.mode == MergeTreeData::MergingParams::Graphite;
    if (do_not_merge_across_partitions_select_final)
    {
        while (it != parts_with_ranges.end())
        {
            it = std::find_if(
                it, parts_with_ranges.end(), [&it](auto & part) { return it->data_part->info.getPartitionId() != part.data_part->info.getPartitionId(); });
            parts_to_merge_ranges.push_back(it);
        }
    }
    else
    {
        /// If do_not_merge_across_partitions_select_final is false we just merge all the parts.
        parts_to_merge_ranges.push_back(parts_with_ranges.end());
    }

    Pipes merging_pipes;
    Pipes no_merging_pipes;

    /// If do_not_merge_across_partitions_select_final is true and num_streams > 1
    /// we will store lonely parts with level > 0 to use parallel select on them.
    RangesInDataParts non_intersecting_parts_by_primary_key;

    auto sorting_expr = storage_snapshot->metadata->getSortingKey().expression;

    if (query_info.prewhere_info || query_info.row_level_filter)
    {
        NameSet columns_to_restore;
        for (const auto & column : storage_snapshot->metadata->getSortingKey().expression->getRequiredColumnsWithTypes())
            columns_to_restore.insert(column.name);
        for (const auto & column : getMergingParamsColumns(data.merging_params))
            columns_to_restore.insert(column);
        restorePrewhereInputs(query_info.row_level_filter.get(), query_info.prewhere_info.get(), columns_to_restore);
    }

    if (distributed_read_bucket_count > 0)
    {
        /// Distributed parallel FINAL: resolve each lane's coordinator-selected marks to local parts, then build
        /// the per-lane merge pipeline (parallel across lanes, as single-node FINAL) via `buildDistributedFinalPipe`.
        UnorderedMapWithMemoryTracking<String, RangesInDataPart> parts_by_name;
        for (const auto & part : parts_with_ranges)
            parts_by_name.emplace(part.data_part->info.getPartNameV1(), part);

        auto resolve_lane_parts = [&](const RangesInDataPartsDescription & marks)
        {
            RangesInDataParts lane_parts;
            lane_parts.reserve(marks.size());
            for (const auto & part_desc : marks)
            {
                auto found_part = parts_by_name.find(part_desc.info.getPartNameV1());
                if (found_part == parts_by_name.end())
                    throw Exception(ErrorCodes::NO_SUCH_DATA_PART,
                        "Distributed read: part {} selected by the coordinator is not available on this replica "
                        "(diverged by merge or replication lag); retry the query", part_desc.info.getPartNameV1());
                RangesInDataPart lane_part = found_part->second;
                lane_part.ranges = part_desc.ranges;
                lane_parts.push_back(std::move(lane_part));
            }
            return lane_parts;
        };

        auto read_lane_in_order = [&](const RangesInDataPartsDescription & marks)
        {
            return read(resolve_lane_parts(marks), index_build_context, column_names, ReadType::InOrder, 1, 0, info.use_uncompressed_cache);
        };
        auto read_non_intersecting = [&](const RangesInDataPartsDescription & marks)
        {
            return readNonIntersectingWithEngineFilter(resolve_lane_parts(marks), index_build_context, num_streams, origin_column_names);
        };

        return buildDistributedFinalPipe(
            distributed_read_task_buckets, storage_snapshot->metadata, data.merging_params,
            block_size.max_block_size_rows, enable_vertical_final, context, out_projection,
            read_lane_in_order, read_non_intersecting);
    }

    for (size_t range_index = 0; range_index < parts_to_merge_ranges.size() - 1; ++range_index)
    {
        /// If do_not_merge_across_partitions_select_final is true and there is only one part in partition
        /// with level > 0 then we won't post-process this part, and if num_streams > 1 we
        /// can use parallel select on such parts.
        /// The parts that were written with a previous version of the sorting key are not sorted by the sorting key
        /// of the table, and they were merged with another notion of what the rows with the same key are.
        const UInt32 sorting_key_version = storage_snapshot->metadata->getSortingKeyVersion();
        const bool some_parts_have_previous_sorting_key = std::any_of(
            parts_to_merge_ranges[range_index], parts_to_merge_ranges[range_index + 1],
            [&](const auto & part) { return part.data_part->getSortingKeyVersion() != sorting_key_version; });

        bool no_merging_final = do_not_merge_across_partitions_select_final &&
            std::distance(parts_to_merge_ranges[range_index], parts_to_merge_ranges[range_index + 1]) == 1 &&
            parts_to_merge_ranges[range_index]->data_part->info.level > 0 &&
            !some_parts_have_previous_sorting_key &&
            !reader_settings.read_in_order &&
            !is_graphite;

        if (no_merging_final)
        {
            non_intersecting_parts_by_primary_key.push_back(std::move(*parts_to_merge_ranges[range_index]));
            continue;
        }

        Pipes pipes;
        /// The virtual row of each of `pipes`, when its parts have one.
        VectorWithMemoryTracking<std::optional<Block>> pipes_virtual_rows;
        {
            RangesInDataParts new_parts;
            size_t current_ranges_marks = 0;

            for (auto part_it = parts_to_merge_ranges[range_index]; part_it != parts_to_merge_ranges[range_index + 1]; ++part_it)
            {
                new_parts.emplace_back(
                    part_it->data_part,
                    part_it->parent_part,
                    part_it->part_index_in_query,
                    part_it->part_starting_offset_in_query,
                    part_it->ranges,
                    part_it->read_hints);
                current_ranges_marks += part_it->getMarksCount();
            }

            if (new_parts.empty())
                continue;

            /// Maximal number of streams could be very small compared to the number of parts. It gets even worse when we split those parts further.
            /// To not produce too many layers, i.e., to wide pipeline, let's limit the number of streams proportionally to the total number of marks in parts.
            const size_t max_layers = std::max<size_t>((num_streams * current_ranges_marks) / total_marks_to_read, 1);

            if (some_parts_have_previous_sorting_key)
            {
                /// Reading in reverse order is not requested when there are such parts, see `requestReadingInOrder`. A read
                /// that is coordinated with other replicas is an exception to that. A table with FINAL is not read with parallel
                /// replicas, and a distributed plan does not read it in order, so such a read does not get here today.
                /// The parts are read forward below, so a read in reverse order is refused, not given in a wrong order.
                if (read_in_reverse)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Reading in reverse order with FINAL is not implemented for data parts with a previous sorting key");

                /// The virtual rows are not set when there are such parts, see `setVirtualRowConversions`.
                chassert(!use_virtual_row);

                /// The parts cannot be compared by their primary index, so there is nothing to split the ranges by:
                /// every part gives one stream sorted by the sorting key of the table, and all of them are merged.
                /// The rows of a part with a previous sorting key are sorted first. The streams go in the order
                /// of the parts, which is what the merge relies on for the rows with the same key.
                Pipes part_pipes;
                for (auto & part : new_parts)
                {
                    const bool need_sorting = !part.data_part->isSortedBySortingKeyOf(storage_snapshot->metadata);

                    /// The offset of a row in its part is the last column to sort by, as it is in a merge that
                    /// sorts the same part (see `MergeTask`): the rows with the same key keep the order they have in the part.
                    /// It is the virtual column: a column of the table with this name would hide it and change which row
                    /// is chosen, so such a table is refused here as well, although its definition is not accepted.
                    if (need_sorting)
                    {
                        MergeTreeData::checkNoColumnHidesPartOffsetForPreviousSortingKeys(*storage_snapshot->metadata);
                        MergeTreeData::checkPartToSortHasNoColumnThatHidesPartOffset(*part.data_part);
                    }

                    static constexpr auto part_offset_column_name = "_part_offset";
                    Names column_names_for_part = column_names;
                    const bool add_part_offset = need_sorting
                        && std::ranges::find(column_names_for_part, part_offset_column_name) == column_names_for_part.end();
                    if (add_part_offset)
                        column_names_for_part.push_back(part_offset_column_name);

                    RangesInDataParts single_part;
                    single_part.push_back(std::move(part));

                    auto part_pipe = read(
                        std::move(single_part),
                        index_build_context,
                        column_names_for_part,
                        need_sorting ? ReadType::Default : ReadType::InOrder,
                        1 /* num_streams */,
                        0 /* min_marks_for_concurrent_read */,
                        info.use_uncompressed_cache);

                    if (part_pipe.empty())
                        continue;

                    part_pipe.addSimpleTransform([sorting_expr](const SharedHeader & header)
                                                 { return std::make_shared<ExpressionTransform>(header, sorting_expr); });

                    if (need_sorting)
                    {
                        SortDescription sort_description_for_part;
                        const auto & sorting_key_columns = storage_snapshot->metadata->getSortingKey().column_names;
                        for (size_t i = 0; i < sorting_key_columns.size(); ++i)
                            sort_description_for_part.emplace_back(sorting_key_columns[i], (!reverse_flags.empty() && reverse_flags[i]) ? -1 : 1);
                        sort_description_for_part.emplace_back(part_offset_column_name, 1);

                        sortPipe(part_pipe, sort_description_for_part, context);

                        if (add_part_offset)
                        {
                            ActionsDAG remove_part_offset_dag(part_pipe.getHeader().getColumnsWithTypeAndName());
                            std::erase_if(remove_part_offset_dag.getOutputs(), [](const auto * node) { return node->result_name == part_offset_column_name; });
                            auto remove_part_offset = std::make_shared<ExpressionActions>(std::move(remove_part_offset_dag));
                            part_pipe.addSimpleTransform([remove_part_offset](const SharedHeader & header)
                                                         { return std::make_shared<ExpressionTransform>(header, remove_part_offset); });
                        }
                    }

                    part_pipes.push_back(std::move(part_pipe));
                }

                if (!part_pipes.empty())
                    pipes.push_back(Pipe::unitePipes(std::move(part_pipes)));
            }
            else if (storage_snapshot->metadata->hasPrimaryKey())
            {
                /// `splitPartsWithRangesByPrimaryKey` calls the getter once per merging pipe, in their order.
                VectorWithMemoryTracking<std::optional<Block>> merging_pipes_virtual_rows;

                // Let's split parts into non intersecting parts ranges and layers to ensure data parallelism of FINAL.
                auto in_order_reading_step_getter
                    = [this, &index_build_context, &column_names, &info, read_type, read_in_reverse, &split_ranges_for_reverse_read,
                       use_virtual_row, &virtual_row_header, &reverse_flags, &merging_pipes_virtual_rows](auto parts)
                {
                    if (use_virtual_row)
                        merging_pipes_virtual_rows.push_back(getFinalMergeVirtualRow(parts, virtual_row_header, reverse_flags, read_in_reverse));

                    if (read_in_reverse)
                        parts = split_ranges_for_reverse_read(std::move(parts));

                    return this->read(
                        std::move(parts),
                        index_build_context,
                        column_names,
                        read_type,
                        1 /* num_streams */,
                        0 /* min_marks_for_concurrent_read */,
                        info.use_uncompressed_cache);
                };

                /// Parts of non-zero level still may contain duplicate PK values to merge on FINAL if there's is_deleted column.
                /// Non-intersecting ranges will just go through extra filter added by createExpressionForIsDeleted() to filter
                /// deleted rows.
                bool split_parts_ranges_into_intersecting_and_non_intersecting_final
                    = settings[Setting::split_parts_ranges_into_intersecting_and_non_intersecting_final] &&
                          !reader_settings.read_in_order && !is_graphite;

                bool split_intersecting_parts_ranges_into_layers
                    = settings[Setting::split_intersecting_parts_ranges_into_layers_final] && !is_graphite;

                /// In case of read-in-order, all layer streams are consumed by a single downstream merging transform,
                /// which cannot start until every layer produces its first block. With a small query limit the result
                /// is expected to come from the first layer only, so splitting into layers would only add work-ahead
                /// that is thrown away once the limit is reached, and would delay the first block. Keep a single
                /// lazy merging stream instead.
                /// Use the hard read limit, which is set only when nothing filters the stream above the reading.
                /// With a filter the query consumes limit / selectivity rows, and the selectivity is unknown here:
                /// for a rare-value filter the single merging stream would process most of the table sequentially,
                /// many times slower than the parallel layered merge.
                const UInt64 hard_limit = query_info.input_order_info ? query_info.input_order_info->limit : 0;
                if (split_intersecting_parts_ranges_into_layers && reader_settings.read_in_order && hard_limit)
                {
                    /// The limit counts rows after the FINAL collapse, while source rows may contain multiple
                    /// versions of the same key. A merge collapses them, so a part of non-zero level contains a
                    /// key at most once (at most twice for Collapsing engines), while an unmerged part may
                    /// contain arbitrarily many versions of a key (e.g. inserted with optimize_on_insert = 0)
                    /// and gives no lower bound on the collapsed size. Count only rows of merged parts and
                    /// divide by the number of parts to estimate a layer's output; keep layers unless the
                    /// limit fits into one layer even under this worst-case duplication.
                    /// The estimate deliberately counts rows that FINAL may still drop (is_deleted tombstones,
                    /// Collapsing rows cancelling across parts, rows masked by lightweight deletes): they are
                    /// assumed to be a small fraction of the data.
                    size_t merged_parts_rows = 0;
                    for (const auto & part : new_parts)
                        if (part.data_part->info.level > 0)
                            merged_parts_rows += part.getRowsCount();

                    const size_t max_collapsed_rows_per_key_in_merged_part
                        = (data.merging_params.mode == MergeTreeData::MergingParams::Collapsing
                           || data.merging_params.mode == MergeTreeData::MergingParams::VersionedCollapsing)
                        ? 2
                        : 1;

                    const size_t rows_per_layer = std::max<size_t>(
                        merged_parts_rows / max_layers / new_parts.size() / max_collapsed_rows_per_key_in_merged_part, 1);
                    if (hard_limit < rows_per_layer)
                    {
                        LOG_TRACE(
                            log,
                            "Skipping split of intersecting ranges into layers for FINAL: reading in order with limit {} "
                            "is expected to consume less than one layer of at least {} rows",
                            hard_limit,
                            rows_per_layer);
                        split_intersecting_parts_ranges_into_layers = false;
                    }
                }

                SplitPartsWithRangesByPrimaryKeyResult split_ranges_result = splitPartsWithRangesByPrimaryKey(
                    storage_snapshot->metadata->getPrimaryKey(),
                    storage_snapshot->metadata->getSortingKey(),
                    sorting_expr,
                    std::move(new_parts),
                    max_layers,
                    context,
                    std::move(in_order_reading_step_getter),
                    split_parts_ranges_into_intersecting_and_non_intersecting_final,
                    split_intersecting_parts_ranges_into_layers);

                for (auto && non_intersecting_parts_range : split_ranges_result.non_intersecting_parts_ranges)
                    non_intersecting_parts_by_primary_key.push_back(std::move(non_intersecting_parts_range));

                /// A layer may produce an empty pipe (the in-order getter creates one source per part,
                /// and a layer may end up with no parts). An empty pipe has no header, so it must not
                /// reach `createProjection` or `addMergingFinal` below. Dropping it is safe here:
                /// unlike the join-by-shards path, the per-layer pipes are simply united, so their
                /// positions carry no meaning.
                for (size_t i = 0; i < split_ranges_result.merging_pipes.size(); ++i)
                {
                    auto & merging_pipe = split_ranges_result.merging_pipes[i];
                    if (merging_pipe.empty())
                        continue;

                    pipes.push_back(std::move(merging_pipe));
                    if (use_virtual_row)
                    {
                        /// The parts' index bounds a layer loosely: a first granule of a sparse part spans many keys.
                        /// The border the layer starts from bounds it exactly; the layers run in the table's order,
                        /// so a forward read starts layer `i` after `borders[i - 1]`, a reverse one after `borders[i]`.
                        auto virtual_row = std::move(merging_pipes_virtual_rows.at(i));
                        const auto & borders = split_ranges_result.borders;
                        const bool has_start_border = read_in_reverse ? (i < borders.size()) : (i > 0);
                        if (has_start_border)
                        {
                            const auto & border = borders[read_in_reverse ? i : (i - 1)];
                            virtual_row = tightenFinalMergeVirtualRow(
                                std::move(virtual_row), border, virtual_row_header, reverse_flags, read_in_reverse);
                        }
                        pipes_virtual_rows.push_back(std::move(virtual_row));
                    }
                }
            }
            else
            {
                if (read_in_reverse)
                    new_parts = split_ranges_for_reverse_read(std::move(new_parts));

                pipes.emplace_back(read(
                    std::move(new_parts),
                    index_build_context,
                    column_names,
                    read_type,
                    max_layers,
                    0,
                    info.use_uncompressed_cache));

                pipes.back().addSimpleTransform([sorting_expr](const SharedHeader & header)
                                                { return std::make_shared<ExpressionTransform>(header, sorting_expr); });
                /// Without a primary key there is nothing to build a virtual row from.
                if (use_virtual_row)
                    pipes_virtual_rows.emplace_back();
            }

            /// Drop temporary columns, added by 'sorting_key_expr'
            if (!out_projection && !pipes.empty())
                out_projection = createProjection(pipes.front().getHeader());
        }

        if (pipes.empty())
            continue;

        Names sort_columns = storage_snapshot->metadata->getSortingKeyColumns();
        SortDescription sort_description;
        sort_description.compile_sort_description = settings[Setting::compile_sort_description];
        sort_description.min_count_to_compile_sort_description = settings[Setting::min_count_to_compile_sort_description];

        size_t sort_columns_size = sort_columns.size();
        sort_description.reserve(sort_columns_size);

        /// When reading in the reverse order, the direction of each sorting key column is flipped.
        const int direction_multiplier = read_in_reverse ? -1 : 1;
        for (size_t i = 0; i < sort_columns_size; ++i)
        {
            if (!reverse_flags.empty() && reverse_flags[i])
                sort_description.emplace_back(sort_columns[i], -1 * direction_multiplier);
            else
                sort_description.emplace_back(sort_columns[i], 1 * direction_multiplier);
        }

        for (size_t i = 0; i < pipes.size(); ++i)
        {
            addMergingFinal(
                pipes[i],
                sort_description,
                data.merging_params,
                storage_snapshot->metadata,
                block_size.max_block_size_rows,
                enable_vertical_final,
                read_in_reverse);

            if (use_virtual_row && pipes_virtual_rows[i])
            {
                pipes[i].addSimpleTransform([&](const SharedHeader & header)
                {
                    return std::make_shared<VirtualRowTransform>(header, *pipes_virtual_rows[i], virtual_row_conversion);
                });
            }
        }

        merging_pipes.emplace_back(Pipe::unitePipes(std::move(pipes)));
    }

    if (!non_intersecting_parts_by_primary_key.empty())
        no_merging_pipes.emplace_back(readNonIntersectingWithEngineFilter(
            std::move(non_intersecting_parts_by_primary_key), index_build_context, num_streams, origin_column_names));

    if (!merging_pipes.empty() && !no_merging_pipes.empty())
    {
        out_projection = {}; /// We do projection here
        Pipes pipes;
        pipes.resize(2);
        pipes[0] = Pipe::unitePipes(std::move(merging_pipes));
        pipes[1] = Pipe::unitePipes(std::move(no_merging_pipes));
        auto conversion_action = ActionsDAG::makeConvertingActions(
            pipes[0].getHeader().getColumnsWithTypeAndName(),
            pipes[1].getHeader().getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Name,
            context);
        auto converting_expr = std::make_shared<ExpressionActions>(std::move(conversion_action));
        pipes[0].addSimpleTransform(
            [converting_expr](const SharedHeader & header)
            {
                return std::make_shared<ExpressionTransform>(header, converting_expr);
            });
        return Pipe::unitePipes(std::move(pipes));
    }
    return merging_pipes.empty() ? Pipe::unitePipes(std::move(no_merging_pipes)) : Pipe::unitePipes(std::move(merging_pipes));
}

const char * ReadFromMergeTree::differenceInAnalysisInputs(const ReadFromMergeTree & other) const
{
    /// The transplant gives each read its own columns to read (`transplantAnalysisToAllReads`), because lazy materialization
    /// can take columns out of the read of one plan only. A read that needs no column has no list of its own: it reads
    /// the column the analysis picked for it, so the analysis must come from a read that needs no column either.
    if (all_column_names.empty() != other.all_column_names.empty())
        return "columns";

    /// The read order is not compared: the ranges do not depend on it, and each read takes it from itself when it reads.
    /// The analysis only names it in `read_type`, for `EXPLAIN`.

    /// For `ORDER BY ... LIMIT n` without `WHERE`, the analysis keeps only the granules whose min-max index says they can
    /// hold the first `n` rows, so its ranges fit only a read with the same sort column, direction and `LIMIT`.
    if (top_k_filter_info != other.top_k_filter_info)
        return "top-K";

    /// A read that replaced the vector column with `_distance` takes the distances from the analysis, which has them only if
    /// the vector index was used for `other`. With equal parameters a primary key condition of one plan only can still keep
    /// the index from being used for `other`, and every row of this read would get distance 0.
    if (vector_search_parameters != other.vector_search_parameters || (isVectorColumnReplaced() && !other.isVectorColumnReplaced()))
        return "vector search";

    /// `LIMIT 0` skips the analysis of ranges.
    if (no_rows_needed != other.no_rows_needed)
        return "LIMIT 0";

    /// `SELECT count() ... WHERE <condition on the primary key>` does not read the granules where the primary key shows
    /// that every row passes the condition: it takes their row count from the index and removes them from the analysis.
    /// Another read given this analysis would skip these granules too, but nothing would count their rows for it.
    if (other.analyzed_result_ptr && other.analyzed_result_ptr->exact_ranges_excluded)
        return "ranges counted from the primary key";

    return nullptr;
}

/// An argument added here that comes from the read has to be compared in `differenceInAnalysisInputs` as well.
ReadFromMergeTree::AnalysisResultPtr ReadFromMergeTree::selectRangesToRead(bool find_exact_ranges) const
{
    const auto & settings = context->getSettingsRef();
    /// The ranges are still needed to coordinate replicas, and to choose a forced or preferred projection.
    const bool skip_ranges_analysis = no_rows_needed && !is_parallel_reading_from_replicas && !settings[Setting::force_optimize_projection]
        && !settings[Setting::prefer_optimize_projection] && settings[Setting::force_optimize_projection_name].value.empty();

    analyzed_result_ptr = selectRangesToRead(
        getParts(),
        mutations_snapshot,
        vector_search_parameters,
        top_k_filter_info,
        storage_snapshot->metadata,
        query_info,
        context,
        requested_num_streams,
        max_block_numbers_to_read,
        data,
        data_settings,
        all_column_names,
        log,
        indexes,
        index_read_tasks,
        find_exact_ranges,
        is_parallel_reading_from_replicas,
        allow_query_condition_cache,
        allow_top_k_prewhere_query_condition_cache,
        supportsSkipIndexesOnDataRead(),
        /// the row limit bounds what the estimates of EXPLAIN WHATIF read, it does not fail the analysis
        /*check_row_limits=*/!context->isExplainWhatIf(),
        skip_ranges_analysis,
        /*report_index_usage=*/true,
        /*stop_at_first_match=*/false,
        index_analysis_done_by_coordinator);

    /// After the row-limit checks above; like them, the analysis totals count the rows before deletes.
    if (const auto * uk_read_snapshot = tryGetDeleteBitmapSnapshot(*storage_snapshot))
        uk_read_snapshot->dropFullyDeadGranules(analyzed_result_ptr->parts_with_ranges);

    return analyzed_result_ptr;
}

ReadFromMergeTree::AnalysisResultPtr ReadFromMergeTree::selectRangesToReadForEstimation(bool allow_query_condition_cache_) const
{
    /// Deliberately not stored in `analyzed_result_ptr`: the result must not become the analysis of the
    /// executed read, which has to re-analyze once its final shape (and with it the TopK gate) is known.
    analyzed_result_for_estimation_ptr = selectRangesToRead(
        getParts(),
        mutations_snapshot,
        vector_search_parameters,
        top_k_filter_info,
        storage_snapshot->metadata,
        query_info,
        context,
        requested_num_streams,
        max_block_numbers_to_read,
        data,
        data_settings,
        all_column_names,
        log,
        indexes,
        index_read_tasks,
        /*find_exact_ranges=*/false,
        is_parallel_reading_from_replicas,
        allow_query_condition_cache && allow_query_condition_cache_,
        allow_top_k_prewhere_query_condition_cache && allow_query_condition_cache_,
        supportsSkipIndexesOnDataRead(),
        /*check_row_limits=*/false,
        /*skip_ranges_analysis=*/false,
        /*report_index_usage=*/false,
        /*stop_at_first_match=*/false);
    return analyzed_result_for_estimation_ptr;
}

ReadFromMergeTree::AnalysisResultPtr ReadFromMergeTree::selectRangesToReadApplyingSkipIndexes() const
{
    if (!supportsSkipIndexesOnDataRead())
        return getOrCreateAnalyzedResult();

    auto result = selectRangesToRead(
        getParts(),
        mutations_snapshot,
        vector_search_parameters,
        top_k_filter_info,
        storage_snapshot->metadata,
        query_info,
        context,
        requested_num_streams,
        max_block_numbers_to_read,
        data,
        data_settings,
        all_column_names,
        log,
        indexes,
        index_read_tasks,
        /*find_exact_ranges=*/false,
        is_parallel_reading_from_replicas,
        allow_query_condition_cache,
        allow_top_k_prewhere_query_condition_cache,
        /*supports_skip_indexes_on_data_read=*/false,
        /*check_row_limits=*/true,
        /*skip_ranges_analysis=*/false,
        /*report_index_usage=*/false,
        /*stop_at_first_match=*/false);

    /// The analysis above records in `indexes` that they are not applied on reading, which is still so for this read.
    indexes->use_skip_indexes_on_data_read = true;

    if (const auto * uk_read_snapshot = tryGetDeleteBitmapSnapshot(*storage_snapshot))
        uk_read_snapshot->dropFullyDeadGranules(result->parts_with_ranges);

    return result;
}

bool ReadFromMergeTree::hasThrowingReadRowLimit() const
{
    const auto & settings = context->getSettingsRef();
    return (settings[Setting::read_overflow_mode] == OverflowMode::THROW && settings[Setting::max_rows_to_read])
        || (context->getClientInfo().distributed_depth > 0
            && settings[Setting::read_overflow_mode_leaf] == OverflowMode::THROW && settings[Setting::max_rows_to_read_leaf]);
}

std::optional<size_t> ReadFromMergeTree::estimateCompressedBytesToRead() const
{
    const auto analysis = analyzed_result_ptr ? analyzed_result_ptr : selectRangesToRead();
    if (!analysis)
        return {};

    /// Reads that are priced per part below, but whose column set is only known once a read task is
    /// built for a concrete part: `getReadTaskColumns` gives every index read task and on-fly mutation
    /// step its own input columns. Patch parts are the same case twice over - `MergeTreeReadPoolBase`
    /// picks them per part and `addPatchPartsColumns` then adds the patch key columns to the main
    /// read, and the patch parts themselves are read in full but are not among `parts_with_ranges`.
    /// They are counted separately from data mutations, so a lightweight update leaves
    /// `hasDataMutations` false. Rather than under-count any of this, decline to answer - the caller
    /// reads that as "could be any size".
    if (!index_read_tasks.empty()
        || (mutations_snapshot && (mutations_snapshot->hasDataMutations() || mutations_snapshot->hasPatchParts())))
        return {};

    /// With the range-splitting fault injection enabled, `spreadMarkRangesAmongStreams` may turn an
    /// ordinary read into an in-order one and append the whole sorting key to the columns it reads,
    /// which the estimate below does not account for because `reader_settings.read_in_order` is not
    /// set. The decision is a per-execution coin flip made when the pipeline is built, long after
    /// this runs, so it cannot be predicted here - decline to answer whenever the injection is armed,
    /// as `capStreamsByReadBytes` already does with the same estimate. The setting is only ever set
    /// by tests, so this costs nothing in production.
    if (context->getSettingsRef()[Setting::merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability] > 0)
        return {};

    Names column_names = analysis->column_names_to_read.empty() ? all_column_names : analysis->column_names_to_read;
    {
        NameSet present(column_names.begin(), column_names.end());
        const auto add_columns = [&](const Names & names_to_add)
        {
            for (const auto & column_name : names_to_add)
                if (present.emplace(column_name).second)
                    column_names.push_back(column_name);
        };

        if (query_info.prewhere_info)
            add_columns(query_info.prewhere_info->prewhere_actions.getRequiredColumnsNames());
        if (query_info.row_level_filter)
            add_columns(query_info.row_level_filter->actions.getRequiredColumnsNames());
        if (analysis->sampling.use_sampling && analysis->sampling.filter_expression)
            add_columns(analysis->sampling.filter_expression->getRequiredColumns().getNames());

        if (reader_settings.read_in_order)
            add_columns(storage_snapshot->metadata->getColumnsRequiredForSortingKey());

        if (reader_settings.apply_deleted_mask)
            add_columns({RowExistsColumn::name});
    }

    if (const auto estimate = estimateReadBytes(
            analysis->parts_with_ranges,
            column_names,
            storage_snapshot,
            mutations_snapshot,
            context,
            context->getSettingsRef(),
            ReadBytesKind::Compressed))
        return estimate;

    /// No per-column estimate is available. Charge every selected part in full rather than giving up:
    /// the caller needs a number it can act on, and over-estimating only makes it act less often.
    size_t total_bytes = 0;
    for (const auto & part : analysis->parts_with_ranges)
    {
        if (__builtin_add_overflow(total_bytes, part.data_part->getTotalColumnsSize().data_compressed, &total_bytes))
            return std::numeric_limits<size_t>::max();
    }
    return total_bytes;
}

namespace
{

/// Check if all columns of all useful skip indexes are also part of the primary key (float columns do not count).
/// When true, skip indexes cannot cause incorrect FINAL results (since PK-based filtering cannot drop parts with overlapping key ranges),
/// so the `findPKRangesForFinalAfterSkipIndex` recovery pass can be skipped.
bool areAllSkipIndexColumnsInPrimaryKey(const KeyDescription & primary_key, const UsefulSkipIndexes & skip_indexes)
{
    NameSet primary_key_columns_set = sortingKeyNamesSafeBeforeFinal(primary_key);

    for (const auto & skip_index : skip_indexes.useful_indices)
    {
        for (const auto & column : skip_index.index->index.column_names)
        {
            if (!primary_key_columns_set.contains(column))
                return false;
        }
    }

    return true;
}

}

/// Whether a JOIN runtime filter on `_part_starting_offset + _part_offset` can prune granules: the global row indexes
/// of the rows of a granule are known without reading anything. A physical column of either name shadows the
/// virtual one, like for `MergeTreeDataSelectExecutor::buildKeyConditionFromTotalOffset`.
static bool isRuntimeFilterGlobalRowIndexUsable(const StorageInMemoryMetadata & metadata)
{
    const auto & columns = metadata.getColumns();
    return !columns.has("_part_offset") && !columns.has("_part_starting_offset");
}

static bool hasRuntimeFilterStatistics(const RuntimeFilterIndexAnalysisDescriptor & descriptor, const StorageInMemoryMetadata & metadata)
{
    return std::ranges::any_of(
        descriptor.getKeyInputs(),
        [&](const String & column) { return StatisticsPartPruner::hasStatisticsForPartPruning(metadata.getColumns().tryGet(column)); },
        &ActionsDAG::Node::result_name);
}

void ReadFromMergeTree::addJoinRuntimeFilterIndexAnalysisOnDataRead(const RuntimeFilterIndexAnalysisDescriptor & descriptor)
{
    const auto & key_name = descriptor.getKeyNode().result_name;
    const auto & filter_id = descriptor.filter_id;
    const auto & metadata = *storage_snapshot->metadata;
    if (descriptor.isGlobalRowIndex())
    {
        if (!isRuntimeFilterGlobalRowIndexUsable(metadata))
            return;
        join_runtime_filters_for_index_analysis.push_back(descriptor);
        LOG_DEBUG(log, "Registered join runtime filter {} on {}", filter_id, key_name);
        return;
    }

    /// Prunable by the primary key, a minmax/set/bloom_filter skip index, or column statistics.
    const auto & primary_key_columns = metadata.getPrimaryKey().column_names;
    const bool is_primary_key_column = descriptor.readsAnyOf(primary_key_columns);

    bool has_applicable_skip_index = false;
    for (const auto & index : metadata.getSecondaryIndices())
    {
        if (index.type != "minmax" && index.type != "set" && index.type != "bloom_filter")
            continue;
        if (descriptor.readsAnyOf(index.column_names))
        {
            has_applicable_skip_index = true;
            break;
        }
    }

    const bool has_applicable_statistics = hasRuntimeFilterStatistics(descriptor, metadata);

    if (!is_primary_key_column && !has_applicable_skip_index && !has_applicable_statistics)
        return;

    join_runtime_filters_for_index_analysis.push_back(descriptor);
    LOG_DEBUG(log, "Registered join runtime filter {} on column {} (primary_key={}, skip_index={}, statistics={})",
        filter_id, key_name, is_primary_key_column, has_applicable_skip_index, has_applicable_statistics);
}

void ReadFromMergeTree::copyJoinRuntimeFilterIndexAnalysisDescriptors(const ReadFromMergeTree & replaced_step)
{
    for (const auto & descr : replaced_step.join_runtime_filters_for_index_analysis)
        addJoinRuntimeFilterIndexAnalysisOnDataRead(descr);
}

ReadFromMergeTree::RuntimeFilterPruning ReadFromMergeTree::makeRuntimeFilterPruning(
    const RuntimeFilterLookupPtr & lookup,
    const VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor> & descriptors,
    const StorageMetadataPtr & metadata,
    const MergeTreeSettings & storage_settings,
    bool use_primary_key,
    bool use_skip_indexes,
    bool part_starting_offsets_known,
    const ContextPtr & local_context,
    bool use_statistics)
{
    RuntimeFilterPruning pruning;
    if (!lookup || descriptors.empty())
        return pruning;

    const auto & settings = local_context->getSettingsRef();
    std::unordered_set<String> ignored_index_names; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- assigned from `parseIdentifiersOrStringLiteralsToSet`, which returns std::unordered_set
    if (settings[Setting::ignore_data_skipping_indexes].changed)
        ignored_index_names = parseIdentifiersOrStringLiteralsToSet(settings[Setting::ignore_data_skipping_indexes].toString(), settings);

    const bool global_row_index_usable = part_starting_offsets_known && isRuntimeFilterGlobalRowIndexUsable(*metadata);
    const auto & pk_columns = metadata->getPrimaryKey().column_names;
    VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor> key_descriptors;
    VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor> global_row_index_descriptors;
    /// The filters that prune by something.
    VectorWithMemoryTracking<String> pruning_filter_ids;
    UnorderedSetWithMemoryTracking<String> seen_index_names;
    for (const auto & descr : descriptors)
    {
        if (descr.isGlobalRowIndex())
        {
            if (global_row_index_usable)
            {
                global_row_index_descriptors.push_back(descr);
                pruning_filter_ids.push_back(descr.filter_id);
            }
            continue;
        }

        /// The predicate on the join keys has a term for every key, even one that prunes nothing.
        key_descriptors.push_back(descr);

        /// The leading primary key column already gives tight bounds. For a later column the primary
        /// index may give no bounds at all when the preceding columns vary across a granule.
        const auto * key_column = descr.tryGetKeyColumn();
        const bool is_leading_pk = key_column && !pk_columns.empty() && pk_columns.front() == key_column->result_name;
        const bool prunes_by_statistics = use_statistics && !is_leading_pk && hasRuntimeFilterStatistics(descr, *metadata);
        pruning.prune_statistics |= prunes_by_statistics;

        /// A key in the primary key prunes by it, not by the skip indexes.
        if (descr.readsAnyOf(pk_columns))
        {
            if (use_primary_key)
            {
                pruning.prune_primary_key = true;
                pruning_filter_ids.push_back(descr.filter_id);
            }
            continue;
        }
        bool prunes_by_skip_index = false;
        if (use_skip_indexes)
        {
            for (const auto & index : metadata->getSecondaryIndices())
            {
                if (ignored_index_names.contains(index.name))
                    continue;
                if (index.type != "minmax" && index.type != "set" && index.type != "bloom_filter")
                    continue;
                if (!descr.readsAnyOf(index.column_names))
                    continue;
                prunes_by_skip_index = true;
                if (seen_index_names.insert(index.name).second)
                    pruning.skip_indexes.push_back(MergeTreeIndexFactory::instance().get(metadata, index, storage_settings));
            }
        }
        if (prunes_by_statistics || prunes_by_skip_index)
            pruning_filter_ids.push_back(descr.filter_id);
    }

    auto make_predicate_builder = [&](RuntimeFilterIndexAnalysisDescriptors keys)
    {
        auto predicate = std::make_shared<const RuntimeFilterPruningPredicate>(std::move(keys), lookup, local_context);
        return [predicate, lookup, local_context](ActionsDAG & dag) -> const ActionsDAG::Node *
        {
            /// Once all filters are ready, the builder owns the same immutable DAG for every part.
            /// Until then, prune with the filters already available and let the pool rebuild the result.
            if (auto ready = predicate->tryGet())
                return *ready ? (*ready)->getOutputs().front() : nullptr;
            return buildRuntimeRangePredicate(*lookup, predicate->getDescriptors(), dag, local_context);
        };
    };

    if (!key_descriptors.empty())
    {
        pruning.key_predicate_builder = make_predicate_builder(key_descriptors);

        /// A `bloom_filter` index answers an `IN` of few values only; a large set or a range is not worth its read.
        const UInt64 bloom_filter_in_cap = settings[Setting::join_runtime_filter_exact_values_limit] / 100;
        pruning.skip_index_filter
            = [lookup, keys = std::move(key_descriptors), bloom_filter_in_cap](const IMergeTreeIndex & index) -> bool
        {
            if (index.index.type != "bloom_filter")
                return true;
            for (const auto & descr : keys)
            {
                if (!descr.readsAnyOf(index.index.column_names))
                    continue;
                auto filter = lookup->find(descr.filter_id);
                if (!filter)
                    return false;
                auto values = filter->getRecordedKeyValues();
                return values && values->size() <= bloom_filter_in_cap;
            }
            return false;
        };
    }

    if (!global_row_index_descriptors.empty())
        pruning.global_row_index_predicate_builder = make_predicate_builder(std::move(global_row_index_descriptors));

    if (!pruning_filter_ids.empty())
    {
        pruning.filters_ready = [lookup, filter_ids = std::move(pruning_filter_ids)]
        {
            /// `find` also returns a filter that is still being built, which prunes nothing yet.
            return std::ranges::all_of(
                filter_ids,
                [&](const String & filter_id)
                {
                    const auto filter = lookup->find(filter_id);
                    return filter && filter->isReady();
                });
        };
    }

    return pruning;
}

void ReadFromMergeTree::buildPartitionPruningIndexes(
    Indexes & indexes,
    const std::shared_ptr<ActionsDAGWithInversionPushDown> & filter_dag_ptr,
    const MergeTreeData & data,
    const ContextPtr & query_context,
    const StorageMetadataPtr & metadata_snapshot,
    bool skip_partition_pruning_,
    bool require_ready_sets)
{
    const auto & settings = query_context->getSettingsRef();
    const bool skip_constant_folding = skip_partition_pruning_ || !settings[Setting::use_constant_folding_in_index_analysis];
    const auto data_settings = data.getSettings();

    if (auto minmax_columns = MergeTreeData::getMinMaxColumns(*metadata_snapshot, data_settings); !minmax_columns.empty())
    {
        auto key_condition_factory = [query_context, metadata_snapshot, skip_partition_pruning_, minmax_columns, data_settings, require_ready_sets](const ActionsDAG *, const ActionsDAG::Node * predicate)
        {
            auto minmax_expression_actions = MergeTreeData::getMinMaxExpr(*metadata_snapshot, data_settings, ExpressionActionsSettings(query_context));
            ActionsDAGWithInversionPushDown wrapped(predicate, query_context, /* boolean_context */ false);
            KeyCondition condition{
                wrapped, query_context, minmax_columns.getNames(), minmax_expression_actions,
                /* single_point_ = */ false,
                /* skip_analysis_ = */ skip_partition_pruning_ || !query_context->getSettingsRef()[Setting::use_partition_pruning],
                require_ready_sets};
            /// The part minmax bound comes from `getExtremes`, which skips NaN.
            condition.relaxAtomsOverNaNHidingColumns(minmax_columns.getTypes());
            return condition;
        };
        indexes.minmax_idx_condition = std::make_shared<ConditionTemplate<KeyCondition>>(filter_dag_ptr, std::move(key_condition_factory), metadata_snapshot, query_context, skip_constant_folding);
    }

    if (metadata_snapshot->hasPartitionKey())
    {
        indexes.partition_pruner.emplace(
            metadata_snapshot,
            *filter_dag_ptr,
            query_context,
            /*strict=*/false,
            /*skip_analysis=*/skip_partition_pruning_ || !settings[Setting::use_partition_pruning],
            require_ready_sets);
    }
}

RangesInDataParts ReadFromMergeTree::filterPartsForStatistics(
    const RangesInDataParts & parts,
    const ActionsDAG::Node * predicate,
    const MergeTreeData & data,
    const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & query_context,
    bool skip_partition_pruning_)
{
    auto filter_dag = std::make_shared<ActionsDAGWithInversionPushDown>(predicate, query_context, /* boolean_context */ true);
    Indexes partition_indexes(nullptr);
    buildPartitionPruningIndexes(partition_indexes, filter_dag, data, query_context, metadata_snapshot, skip_partition_pruning_, /* require_ready_sets */ true);
    IndexStats unused_stats;
    /// Execution checks forced index usage after it builds subquery sets.
    return MergeTreeDataSelectExecutor::filterPartsByPartition(
        parts, partition_indexes.partition_pruner, partition_indexes.minmax_idx_condition,
        std::nullopt, metadata_snapshot, data, query_context, nullptr, getLogger("ReadFromMergeTree"), unused_stats,
        /* check_index_usage */ false);
}

ReadFromMergeTree::IndexAnalysisFilter ReadFromMergeTree::prepareIndexAnalysisFilter(
    const ActionsDAG * filter_actions_dag_,
    const MergeTreeData::MergingParams & merging_params,
    const StorageInMemoryMetadata & metadata,
    bool is_final,
    const ContextPtr & query_context,
    bool skip_partition_pruning)
{
    std::optional<ActionsDAG> graphite_final_filter;
    if (filter_actions_dag_ && is_final && merging_params.mode == MergeTreeData::MergingParams::Graphite)
    {
        graphite_final_filter = buildGraphiteFinalIndexFilter(*filter_actions_dag_, merging_params.graphite_params.path_column_name, metadata);
        filter_actions_dag_ = graphite_final_filter ? &*graphite_final_filter : nullptr;
    }

    std::optional<ActionsDAG> filter_without_type_hints;
    if (filter_actions_dag_)
    {
        filter_without_type_hints = buildIndexFilterWithoutRedundantTypeHints(*filter_actions_dag_, metadata);
        if (filter_without_type_hints)
            filter_actions_dag_ = &*filter_without_type_hints;
    }

    /// The wrapper clones the predicate, so `graphite_final_filter` and `filter_without_type_hints` may be destroyed on return.
    auto dag = std::make_shared<ActionsDAGWithInversionPushDown>(
        filter_actions_dag_ ? filter_actions_dag_->getOutputs().front() : nullptr, query_context, /* boolean_context */ true);
    const bool skip_constant_folding
        = skip_partition_pruning || !query_context->getSettingsRef()[Setting::use_constant_folding_in_index_analysis];
    return {std::move(dag), skip_constant_folding};
}

ConditionTemplate<KeyCondition>::Ptr ReadFromMergeTree::buildPrimaryKeyCondition(
    const IndexAnalysisFilter & filter,
    const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & query_context)
{
    auto key_condition_factory = [query_context, metadata_snapshot](const ActionsDAG *, const ActionsDAG::Node * predicate)
    {
        ActionsDAGWithInversionPushDown wrapped(predicate, query_context, /* boolean_context */ false);
        return KeyCondition{wrapped, query_context, metadata_snapshot->getPrimaryKey(), /* single_point_ = */ false, !query_context->getSettingsRef()[Setting::use_primary_key]};
    };
    return std::make_shared<ConditionTemplate<KeyCondition>>(
        filter.dag, std::move(key_condition_factory), metadata_snapshot, query_context, filter.skip_constant_folding);
}

void ReadFromMergeTree::buildKeyConditions(
    std::optional<ReadFromMergeTree::Indexes> & indexes,
    const IndexAnalysisFilter & filter,
    const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & query_context)
{
    indexes.emplace(buildPrimaryKeyCondition(filter, metadata_snapshot, query_context));

    {
        auto key_condition_factory = [query_context](const ActionsDAG *, const ActionsDAG::Node * predicate)
        {
            ActionsDAGWithInversionPushDown wrapped(predicate, query_context, /* boolean_context */ false);
            return KeyCondition{wrapped, query_context, {}, std::make_shared<ExpressionActions>(ActionsDAG(NamesAndTypesList{}))};
        };
        indexes->key_condition_rpn_template = std::make_shared<ConditionTemplate<KeyCondition>>(filter.dag, std::move(key_condition_factory), metadata_snapshot, query_context, filter.skip_constant_folding);
    }
}

bool canSkipIndexBeUsedForTopKFiltering(const IndexDescription & index, const TopKFilterInfo & top_k_filter_info)
{
    if (!index.isSimpleSingleColumnIndex()
        || index.type != "minmax"
        || top_k_filter_info.column_name != index.column_names[0])
        return false;

    /// The skip-index top-k path ranks granules via raw Field comparison
    /// (MinMaxGranuleItem::operator<) which does not respect nulls_direction
    /// or collation. Only allow types where raw Field ordering matches
    /// the ORDER BY semantics.
    /// TODO: generalize MinMaxGranuleItem comparison and getTopKMarks to use
    /// nulls_direction/collator so this restriction can be lifted.
    if (top_k_filter_info.data_type->isNullable()
        || !top_k_filter_info.data_type->isValueRepresentedByNumber())
        return false;

    if (top_k_filter_info.threshold_tracker
        && top_k_filter_info.threshold_tracker->getCollator())
        return false;

    /// The `minmax` index leaves NaN out of the granule bounds. That is harmless while NaN ranks last,
    /// but under NULLS FIRST a granule whose finite values are all beyond the threshold would be
    /// skipped together with the NaN rows it holds, which rank before the threshold. The max is also
    /// NaN for an all-NaN granule and for an index granule merging an all-NaN range with finite ones,
    /// which a DESC ranking puts first and a DESC threshold skips. So a float key needs ASC NULLS LAST;
    /// without a threshold tracker, tryOptimizeTopK has already checked NULLS FIRST.
    if (hasTypeThatCanContainFloat(top_k_filter_info.data_type)
        && (top_k_filter_info.direction != 1
            || (top_k_filter_info.threshold_tracker && top_k_filter_info.threshold_tracker->getNullsDirection() != 1)))
        return false;

    return true;
}

void ReadFromMergeTree::buildOffsetAndSkipIndexConditions(
    ReadFromMergeTree::Indexes & indexes,
    const IndexAnalysisFilter & filter,
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeSettings & data_settings,
    [[maybe_unused]] const std::optional<VectorSearchParameters> & vector_search_parameters,
    const std::optional<TopKFilterInfo> & top_k_filter_info,
    const ContextPtr & query_context,
    bool is_final)
{
    const auto & primary_key = metadata_snapshot->getPrimaryKey();
    const auto & settings = query_context->getSettingsRef();

    /// Perform virtual column key analysis only when no corresponding physical columns exist.
    const auto & columns = metadata_snapshot->getColumns();
    if (!columns.has("_part_offset") && !columns.has("_part"))
        indexes.part_offset_condition = MergeTreeDataSelectExecutor::buildKeyConditionFromPartOffset(filter.dag, metadata_snapshot, filter.skip_constant_folding, query_context);
    if (!columns.has("_part_offset") && !columns.has("_part_starting_offset"))
        indexes.total_offset_condition = MergeTreeDataSelectExecutor::buildKeyConditionFromTotalOffset(filter.dag, metadata_snapshot, filter.skip_constant_folding, query_context);

    indexes.use_skip_indexes = settings[Setting::use_skip_indexes];
    if (is_final && !settings[Setting::use_skip_indexes_if_final])
        indexes.use_skip_indexes = false;

    if (!indexes.use_skip_indexes)
        return;

    const auto & all_indexes = metadata_snapshot->getSecondaryIndices();

    if (all_indexes.empty())
        return;

    std::unordered_set<std::string> ignored_index_names; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- assigned from `parseIdentifiersOrStringLiteralsToSet`, which returns std::unordered_set

    if (settings[Setting::ignore_data_skipping_indexes].changed)
    {
        const auto & indices = settings[Setting::ignore_data_skipping_indexes].toString();
        ignored_index_names = parseIdentifiersOrStringLiteralsToSet(indices, settings);
    }

    UsefulSkipIndexes skip_indexes;

    /// Unset when there is no filter or it has `indexHint`, whose arguments live in a DAG of their own.
    std::optional<NameSet> filter_leaf_names;
    if (filter.dag->dag)
    {
        filter_leaf_names.emplace();
        for (const auto & node : filter.dag->dag->getNodes())
        {
            if (node.type == ActionsDAG::ActionType::FUNCTION && node.function_base->getName() == "indexHint")
            {
                filter_leaf_names.reset();
                break;
            }
            if (node.type == ActionsDAG::ActionType::INPUT || node.type == ActionsDAG::ActionType::COLUMN
                || node.type == ActionsDAG::ActionType::PLACEHOLDER)
                filter_leaf_names->insert(node.result_name);
        }
    }

    for (const auto & index : all_indexes)
    {
        if (ignored_index_names.contains(index.name))
            continue;

        auto index_helper = MergeTreeIndexFactory::instance().get(metadata_snapshot, index, data_settings);

        /// Inert indices (a removed index type kept only for attach compatibility) hold no data and
        /// cannot answer queries. Skip them so a filtered query does not throw building the condition.
        if (index_helper->isInert())
            continue;

        /// The conditions of the index types other than `minmax`, which has a `KeyCondition`, find the index expression by name.
        if (index.type != "minmax" && usesOtherImplicitTimeZone(index.expression->getActionsDAG()))
            continue;

        ConditionTemplate<MergeTreeIndexConditionPtr>::Factory factory;
        if (index_helper->isVectorSimilarityIndex())
        {
#if USE_USEARCH
            factory = [index_helper, query_context, vector_search_parameters](const ActionsDAG *, const ActionsDAG::Node * predicate)
            {
                const auto & vector_similarity_index = typeid_cast<const MergeTreeIndexVectorSimilarity &>(*index_helper);
                return vector_similarity_index.createIndexCondition(predicate, query_context, vector_search_parameters);
            };
#endif
        }
        else
        {
            factory = [index_helper, query_context](const ActionsDAG *, const ActionsDAG::Node * predicate) -> MergeTreeIndexConditionPtr
            {
                if (!predicate)
                    return nullptr;
                return index_helper->createIndexCondition(predicate, query_context);
            };
        }

        if (!filter_leaf_names || index_helper->mayBeUsefulForFilter(*filter_leaf_names))
        {
            auto condition_template = std::make_shared<ConditionTemplate<MergeTreeIndexConditionPtr>>(filter.dag, std::move(factory), metadata_snapshot, query_context, filter.skip_constant_folding);

            const auto & unsubstituted = condition_template->generateUnsubstituted();
            if (unsubstituted && !unsubstituted->alwaysUnknownOrTrue())
                skip_indexes.useful_indices.emplace_back(index_helper, std::move(condition_template));
        }

        if (settings[Setting::use_skip_indexes_for_top_k] && top_k_filter_info
            && canSkipIndexBeUsedForTopKFiltering(index_helper->index, *top_k_filter_info))
        {
            skip_indexes.skip_index_for_top_k_filtering = index_helper;
            LOG_TRACE(getLogger("MergeTreeSkipIndexReader"), "Selected index {} on column {} for top-K optimization, k = {}, direction = {}, sort columns = {}",
                        index_helper->index.name, top_k_filter_info->column_name, top_k_filter_info->limit_n, top_k_filter_info->direction, top_k_filter_info->num_sort_columns);
            if (settings[Setting::use_skip_indexes_on_data_read])
                skip_indexes.threshold_tracker = top_k_filter_info->threshold_tracker;
        }
    }

    indexes.use_skip_indexes_for_disjunctions = settings[Setting::use_skip_indexes_for_disjunctions]
                                                    && skip_indexes.useful_indices.size() > 1
                                                    && !indexes.key_condition_rpn_template->generateUnsubstituted().hasOnlyConjunctions()
                                                    && MergeTreeDataSelectExecutor::isRPNSizeAllowedForSkipIndexesForDisjunctions(
                                                        indexes.key_condition_rpn_template->generateUnsubstituted().getRPN().size(), settings);

    indexes.use_skip_indexes_if_final_exact_mode = indexes.use_skip_indexes && !skip_indexes.empty()
                                                        && is_final
                                                        && settings[Setting::use_skip_indexes_if_final_exact_mode]
                                                        && !areAllSkipIndexColumnsInPrimaryKey(primary_key, skip_indexes);

    indexes.skip_indexes = std::move(skip_indexes);
}

namespace
{

/// A copy of `metadata` with the primary key cut to its first `prefix_size` columns.
StorageMetadataPtr getMetadataWithPrimaryKeyPrefix(const StorageMetadataPtr & metadata, size_t prefix_size)
{
    auto res = std::make_shared<StorageInMemoryMetadata>(*metadata);
    auto & primary_key = res->primary_key;
    chassert(prefix_size > 0 && prefix_size < primary_key.column_names.size());

    primary_key.column_names.resize(prefix_size);
    primary_key.data_types.resize(prefix_size);
    if (primary_key.reverse_flags.size() > prefix_size)
        primary_key.reverse_flags.resize(prefix_size);

    Block sample_block;
    for (const auto & column_name : primary_key.column_names)
        sample_block.insert(primary_key.sample_block.getByName(column_name));
    primary_key.sample_block = std::move(sample_block);

    auto dag = primary_key.expression->getActionsDAG().clone();
    dag.removeUnusedActions(primary_key.column_names);
    primary_key.expression = std::make_shared<ExpressionActions>(std::move(dag), primary_key.expression->getSettings());

    if (primary_key.expression_list_ast && primary_key.expression_list_ast->children.size() > prefix_size)
    {
        auto expression_list = primary_key.expression_list_ast->clone();
        expression_list->children.resize(prefix_size);
        primary_key.expression_list_ast = std::move(expression_list);
    }

    return res;
}

}

/// The filters of the read build their `IN (subquery)` sets in place, which consumes the plan of the subquery, so a
/// plan-based parallel replicas fragment can ship such a set only as its values (see `FutureSetFromSubquery::markShippedAsValues`),
/// and only within the transfer limits: a bigger set does not keep them. A set without its values, bigger than the transfer
/// limits or than `use_index_for_in_with_subqueries_max_values`, keeps the read local.
static std::optional<SizeLimits> keepSetElementsForParallelReplicas(const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    if (!settings[Setting::parallel_replicas_plan_based] || !context->canUseParallelReplicasOnInitiator())
        return {};
    return SizeLimits(settings[Setting::max_rows_to_transfer], settings[Setting::max_bytes_to_transfer], OverflowMode::BREAK);
}

void ReadFromMergeTree::buildIndexes(
    std::optional<ReadFromMergeTree::Indexes> & indexes,
    const ActionsDAG * filter_actions_dag_,
    const MergeTreeData & data,
    const RangesInDataParts & parts,
    const std::optional<VectorSearchParameters> & vector_search_parameters,
    const std::optional<TopKFilterInfo> & top_k_filter_info,
    const ContextPtr & query_context,
    const SelectQueryInfo & query_info_,
    const StorageMetadataPtr & metadata_snapshot,
    bool skip_partition_pruning_)
{
    indexes.reset();

    const auto filter = prepareIndexAnalysisFilter(
        filter_actions_dag_, data.merging_params, *metadata_snapshot, query_info_.isFinal(), query_context, skip_partition_pruning_);

    buildKeyConditions(indexes, filter, metadata_snapshot, query_context);

    buildPartitionPruningIndexes(*indexes, filter.dag, data, query_context, metadata_snapshot, skip_partition_pruning_);

    indexes->part_values
        = MergeTreeDataSelectExecutor::filterPartsByVirtualColumns(
            metadata_snapshot, data, parts, filter.dag->predicate, query_context, keepSetElementsForParallelReplicas(query_context));

    buildOffsetAndSkipIndexConditions(
        *indexes, filter, metadata_snapshot, *data.getSettings(), vector_search_parameters, top_k_filter_info, query_context,
        query_info_.isFinal());

    /// The data parts written with a previous version of the sorting key (see `StorageInMemoryMetadata::previous_sorting_keys`)
    /// have the primary index for the primary key of that version, so each of these versions gets a key condition of its own.
    const UInt32 sorting_key_version = metadata_snapshot->getSortingKeyVersion();
    bool some_parts_have_previous_sorting_key = false;
    for (const auto & part : parts)
    {
        const UInt32 version = part.data_part->getSortingKeyVersion();
        if (version == sorting_key_version)
            continue;

        some_parts_have_previous_sorting_key = true;
        if (indexes->key_conditions_for_previous_sorting_keys.contains(version))
            continue;

        auto metadata_of_version = StorageInMemoryMetadata::getForSortingKeyVersion(metadata_snapshot, version);
        const auto & previous_primary_key = metadata_of_version->getPrimaryKey();
        if (previous_primary_key.column_names.empty())
            continue;

        /// FINAL chooses a row among the rows with the same value of the sorting key of the table. A condition
        /// on a column outside of that key can hold for one of these rows and not for another one, so excluding
        /// the rows by it before FINAL could change which row is chosen. The primary key of the table is inside
        /// its sorting key, which makes its condition safe. Of a previous primary key, only the longest prefix
        /// that is inside the sorting key of the table is used: the condition is built for that prefix, and
        /// the index analysis of a part uses only the columns of its index that the condition knows.
        if (query_info_.isFinal())
        {
            const auto & sorting_key_columns = metadata_snapshot->getSortingKey().column_names;
            const auto & previous_columns = previous_primary_key.column_names;
            size_t safe_prefix_size = 0;
            while (safe_prefix_size < previous_columns.size()
                && std::ranges::find(sorting_key_columns, previous_columns[safe_prefix_size]) != sorting_key_columns.end())
                ++safe_prefix_size;

            if (safe_prefix_size == 0)
                continue;

            if (safe_prefix_size < previous_columns.size())
                metadata_of_version = getMetadataWithPrimaryKeyPrefix(metadata_of_version, safe_prefix_size);
        }

        indexes->key_conditions_for_previous_sorting_keys.emplace(version, Indexes::KeyConditionForSortingKeyVersion{
            .metadata = metadata_of_version,
            .key_condition = buildPrimaryKeyCondition(filter, metadata_of_version, query_context),
            .pk_to_minmax_slot = MergeTreeDataSelectExecutor::buildPrimaryKeyToMinMaxSlotMapping(metadata_of_version, data.getSettings())});
    }

    /// In the exact mode of skip indexes with FINAL, the ranges that a skip index has left are extended by the ranges
    /// of the other parts with the same values of the primary key. The parts with a previous sorting key
    /// cannot be compared with the others by their primary index, so the skip indexes are not used when such parts
    /// are read. The parts that the query prunes by partition do not count: the indexes for that are built above,
    /// and the use of the skip indexes is decided here once for the step.
    if (some_parts_have_previous_sorting_key && indexes->use_skip_indexes_if_final_exact_mode)
    {
        ReadFromMergeTree::IndexStats unused_index_stats;
        const auto parts_to_read = MergeTreeDataSelectExecutor::filterPartsByPartition(
            parts, indexes->partition_pruner, indexes->minmax_idx_condition, indexes->part_values,
            metadata_snapshot, data, query_context, /*max_block_numbers_to_read=*/ nullptr, getLogger("ReadFromMergeTree"),
            unused_index_stats, /*check_index_usage=*/ false);

        const bool some_parts_to_read_have_previous_sorting_key = std::ranges::any_of(
            parts_to_read, [&](const auto & part) { return part.data_part->getSortingKeyVersion() != sorting_key_version; });

        if (some_parts_to_read_have_previous_sorting_key)
        {
            indexes->use_skip_indexes = false;
            indexes->use_skip_indexes_for_disjunctions = false;
            indexes->use_skip_indexes_if_final_exact_mode = false;
            indexes->skip_indexes = {};
        }
    }
}

static bool hasPartsWithAnotherSortingKeyVersion(const RangesInDataParts & parts, const StorageInMemoryMetadata & metadata)
{
    const UInt32 sorting_key_version = metadata.getSortingKeyVersion();
    return std::ranges::any_of(parts, [&](const auto & part) { return part.data_part->getSortingKeyVersion() != sorting_key_version; });
}

/// The number of leading columns of the sorting key of the metadata that the rows of every part are sorted by,
/// see `ReadFromMergeTree::getSortedPrefixSizeOfSortingKey`.
static size_t getSortedPrefixSizeOfSortingKeyOf(const RangesInDataParts & parts, const StorageMetadataPtr & metadata)
{
    const UInt32 sorting_key_version = metadata->getSortingKeyVersion();
    size_t res = std::numeric_limits<size_t>::max();

    /// The answer is the same for all the parts of one version, and there are few versions.
    std::optional<UInt32> checked_version;
    for (const auto & part : parts)
    {
        const UInt32 part_version = part.data_part->getSortingKeyVersion();
        if (part_version == sorting_key_version || part_version == checked_version)
            continue;

        res = std::min(res, part.data_part->getSortedPrefixSizeOfSortingKeyOf(metadata));
        checked_version = part_version;
    }

    return res;
}

size_t ReadFromMergeTree::getSortedPrefixSizeOfSortingKey() const
{
    /// The same sources of the answer as in `hasPartsWithPreviousSortingKey`.
    if (analyzed_result_ptr)
        return analyzed_result_ptr->sorted_prefix_size_of_sorting_key;

    if (!sorted_prefix_size_of_sorting_key)
        sorted_prefix_size_of_sorting_key = prepared_parts
            ? getSortedPrefixSizeOfSortingKeyOf(*prepared_parts, storage_snapshot->metadata)
            : std::numeric_limits<size_t>::max();

    return *sorted_prefix_size_of_sorting_key;
}

bool ReadFromMergeTree::hasPartsWithPreviousSortingKey() const
{
    /// The parts that are left after the analysis. They are moved out of the result when the pipeline is built,
    /// so the result keeps the answer.
    if (analyzed_result_ptr)
        return analyzed_result_ptr->has_parts_with_previous_sorting_key;

    /// Before the analysis: all the parts of the table. The answer can become "no" after the analysis, but not the other way.
    if (!has_parts_with_previous_sorting_key)
        has_parts_with_previous_sorting_key = prepared_parts && hasPartsWithAnotherSortingKeyVersion(*prepared_parts, *storage_snapshot->metadata);

    return *has_parts_with_previous_sorting_key;
}

bool ReadFromMergeTree::hasPartsToReadWithPreviousSortingKey() const
{
    if (!hasPartsWithPreviousSortingKey())
        return false;

    /// The parts are chosen already, or they cannot be chosen yet: the filters of the query are in the step
    /// once the indexes are built (see `applyFilters`).
    if (analyzed_result_ptr || !indexes)
        return true;

    selectRangesToRead();
    return hasPartsWithPreviousSortingKey();
}

String SkipIndexOrderCache::makeKey(const IMergeTreeDataPart & part)
{
    if (const auto * parent_part = part.getParentPart())
        return parent_part->name + "/" + part.name;
    return part.name;
}

bool ReadFromMergeTree::isRowPolicyDeferredAfterFinal() const
{
    if (!isQueryWithFinal() || !query_info.row_level_filter)
        return false;

    if (!context->getSettingsRef()[Setting::apply_row_policy_after_final])
        return false;

    NameSet sorting_key_set = getSortingKeyNamesSafeBeforeFinal(storage_snapshot);

    const auto * filter_output = &query_info.row_level_filter->actions.findInOutputs(
        query_info.row_level_filter->column_name);

    /// Safe to apply before FINAL only if the policy is Sorting-Key-only (verdict
    /// is the same for every row of a dedup group) and deterministic
    /// (no `rand` flipping the winner)
    return !(isNodeOverSortingKey(filter_output, sorting_key_set) && isNodeDeterministic(filter_output));
}

bool ReadFromMergeTree::isPrewhereDeferredAfterFinal() const
{
    if (!isQueryWithFinal())
        return false;

    /// PREWHERE must run after the row policy, so deferred row policy defers PREWHERE as well
    return context->getSettingsRef()[Setting::apply_prewhere_after_final] || isRowPolicyDeferredAfterFinal();
}

/// A PREWHERE read step may read the columns of later steps over the same storage column ahead of their
/// evaluation (see `tryBuildPrewhereSteps`). The reader converts a column from the type a part stores and
/// fills a column a part lacks from its default expression on the whole block it reads, before any step
/// filter, and either may throw on the rows an earlier condition rejects. So read ahead only when no part
/// needs that for a column PREWHERE reads, and no on-the-fly mutation or masking policy rewrites columns at
/// read time. The decision is per query because the steps are built once for all parts.
bool ReadFromMergeTree::canReadColumnsAhead(const Names & column_names, const RangesInDataParts & parts) const
{
    if (mutations_snapshot
        && (mutations_snapshot->hasDataMutations() || mutations_snapshot->hasAlterMutations() || mutations_snapshot->hasMetadataMutations()))
        return false;

    if (data.hasEnabledMaskingPolicies(context))
        return false;

    const auto & columns = storage_snapshot->metadata->getColumns();
    VectorWithMemoryTracking<NameAndTypePair> storage_columns;
    NameSet seen_storage_columns;
    for (const auto & column_name : column_names)
    {
        auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name);
        if (!column || !seen_storage_columns.insert(column->getNameInStorage()).second)
            continue;
        storage_columns.push_back(columns.getPhysical(column->getNameInStorage()));
    }

    for (const auto & part : parts)
    {
        const auto & part_columns = part.data_part->getColumnsDescription();
        for (const auto & storage_column : storage_columns)
        {
            const auto * part_column = part_columns.tryGet(storage_column.name);
            if (!part_column || !part_column->type->equals(*storage_column.type))
                return false;
        }
    }

    return true;
}

bool ReadFromMergeTree::canReadPrewhereColumnsAhead(const RangesInDataParts & parts) const
{
    return query_info.prewhere_info && canReadColumnsAhead(query_info.prewhere_info->prewhere_actions.getRequiredColumnsNames(), parts);
}

void ReadFromMergeTree::deferFiltersAfterFinalIfNeeded()
{
    if (!isQueryWithFinal())
        return;

    const auto & settings = context->getSettingsRef();

    if (isRowPolicyDeferredAfterFinal())
        deferred_row_level_filter = query_info.row_level_filter;
    if (query_info.prewhere_info && isPrewhereDeferredAfterFinal())
        deferred_prewhere_info = query_info.prewhere_info;

    /// Don't prune partitions unless the partition key is determined by the sorting key:
    /// when FINAL merges across partitions, rows with the same primary key in different
    /// partitions must all participate in deduplication, so partition pruning would drop
    /// rows that affect the FINAL result.
    ///
    /// Users whose data structure guarantees same-PK rows cannot span partitions (e.g. event-log
    /// tables whose partition column is set at insert time and never changes) can opt out via
    /// `defer_partition_pruning_after_final = 0` to restore pre-26.3 performance.
    if (settings[Setting::defer_partition_pruning_after_final]
        && !doNotMergePartsAcrossPartitionsFinal()
        && storage_snapshot->metadata->hasPartitionKey())
    {
        const auto & partition_key = storage_snapshot->metadata->getPartitionKey();
        const auto & sorting_key_columns = storage_snapshot->metadata->getSortingKeyColumns();
        NameSet sorting_key_set(sorting_key_columns.begin(), sorting_key_columns.end());

        const auto & partition_expr_names = partition_key.column_names;
        bool exprs_match = std::all_of(
            partition_expr_names.begin(), partition_expr_names.end(),
            [&](const auto & expr_name) { return sorting_key_set.contains(expr_name); });

        const auto & partition_required_columns = partition_key.expression->getRequiredColumnsWithTypes();
        bool columns_match = std::all_of(
            partition_required_columns.begin(), partition_required_columns.end(),
            [&](const auto & col) { return sorting_key_set.contains(col.name); });

        /// "Determined by the sorting key" holds for value identity, not for comparator equality, and
        /// the two differ for floating-point columns: `-0.0` compares equal to `0.0`, and every `NaN`
        /// bit pattern compares equal to every other. A partition expression can tell exactly those
        /// values apart - `toString(f)` maps `-0.0` and `0.0` to `'-0'` and `'0'`,
        /// `reinterpretAsUInt64(f)` separates `NaN` payloads - so two rows of one deduplication group
        /// can sit in different partitions. Pruning then drops the partition holding the group's
        /// winner and the superseded row survives the FINAL merge.
        bool reads_float_column = std::any_of(
            partition_required_columns.begin(), partition_required_columns.end(),
            [](const auto & col)
            {
                return anyInTypeTree(*col.type, [](const IDataType & type) { return WhichDataType(type).isFloat(); });
            });

        /// So is a NULL key column whose stored value `assumeNotNull` puts into the partition expression. This holds even
        /// when the sorting key has that expression: a sparse column does not store the value and reads back another one.
        bool reads_value_under_null
            = QueryPlanOptimizations::dagReadsUnspecifiedValueUnderNull(partition_key.expression->getActionsDAG());

        skip_partition_pruning = (!exprs_match && !columns_match) || reads_float_column || reads_value_under_null;
    }
}

void ReadFromMergeTree::applyFilters(ActionDAGNodes added_filter_nodes)
{
    if (!indexes)
    {
        /// The filters of a plan fragment of parallel replicas have join runtime filters already, while a plan optimized once
        /// gets them after this analysis. They are useless here, and with them the query condition cache would never be used.
        ActionsDAG::NodeRawConstPtrs filter_nodes;
        filter_actions_dag_conditions.clear();
        for (const auto * node : added_filter_nodes.nodes)
        {
            /// The name of an alias would get into the key of the query condition cache. An alias also keeps the name of the whole
            /// condition after a part of it was removed.
            const auto * filter_node = node->getWithoutAlias();
            if (!ActionsDAG::dependsOnJoinRuntimeFilter(filter_node))
            {
                filter_nodes.push_back(filter_node);
                filter_actions_dag_conditions.insert(node->result_name);
                continue;
            }

            for (const auto * condition : ActionsDAG::extractConjunctionAtomsInWrittenOrder(filter_node))
            {
                if (ActionsDAG::dependsOnJoinRuntimeFilter(condition))
                    continue;
                filter_nodes.push_back(condition);
                filter_actions_dag_conditions.insert(condition->result_name);
            }
        }

        auto node_name_to_input = query_info.buildNodeNameToInputNodeColumn();
        auto dag = ActionsDAG::buildFilterActionsDAG(filter_nodes, node_name_to_input);
        filter_actions_dag = dag ? std::make_shared<const ActionsDAG>(std::move(*dag)) : nullptr;

        /// NOTE: Currently we store two DAGs for analysis:
        /// (1) SourceStepWithFilter::filter_nodes, (2) query_info.filter_actions_dag. Make sure they are consistent.
        /// TODO: Get rid of filter_actions_dag in query_info after we move analysis of
        /// parallel replicas and unused shards into optimization, similar to projection analysis.
        if (filter_actions_dag)
            query_info.filter_actions_dag = filter_actions_dag;

        /// don't let deferred filters participate in index analysis
        /// otherwise partition pruning / skip indexes could drop data that FINAL still needs
        const ActionsDAG * index_filter_dag = query_info.filter_actions_dag.get();
        std::shared_ptr<const ActionsDAG> index_filter_dag_without_deferred;

        deferFiltersAfterFinalIfNeeded();
        if (deferred_row_level_filter || deferred_prewhere_info)
        {
            /// exclude deferred filters from index analysis, but keep sorting-key AND atoms
            NameSet deferred_column_names;
            if (deferred_row_level_filter)
                deferred_column_names.insert(deferred_row_level_filter->column_name);
            if (deferred_prewhere_info)
                deferred_column_names.insert(deferred_prewhere_info->prewhere_column_name);

            NameSet sorting_key_set = sortingKeyNamesSafeBeforeFinal(storage_snapshot->metadata->getSortingKey());

            ActionsDAG::NodeRawConstPtrs index_nodes;

            /// collect sorting-key-only atoms from a (possibly nested) AND tree
            std::function<void(const ActionsDAG::Node *)> collect_sorting_key_atoms =
                [&](const ActionsDAG::Node * n)
            {
                if (isNodeOverSortingKey(n, sorting_key_set))
                {
                    index_nodes.push_back(n);
                    return;
                }
                if (n->type == ActionsDAG::ActionType::FUNCTION
                    && n->function_base && n->function_base->getName() == "and")
                {
                    for (const auto * child : n->children)
                        collect_sorting_key_atoms(child);
                }
            };

            for (const auto * node : added_filter_nodes.nodes)
            {
                if (!deferred_column_names.contains(node->result_name))
                    index_nodes.push_back(node);
                else
                    collect_sorting_key_atoms(node);
            }

            auto idx_dag = ActionsDAG::buildFilterActionsDAG(index_nodes, node_name_to_input);
            if (idx_dag)
                index_filter_dag_without_deferred = std::make_shared<const ActionsDAG>(std::move(*idx_dag));
            /// nullptr is fine here: all filters are deferred, nothing left for indexes
            index_filter_dag = index_filter_dag_without_deferred.get();

            LOG_DEBUG(
                log,
                "Excluding deferred filters from index analysis: row_policy={}, prewhere={}",
                deferred_row_level_filter != nullptr,
                deferred_prewhere_info != nullptr);
        }

        /// Build indexes before PREWHERE sets. KeyCondition (inside buildIndexes) calls
        /// buildOrderedSetInplace only for IN sets whose left argument maps to key columns,
        /// so ordered sets are built only when actually needed for primary key analysis.
        /// Building indexes first is important because the set is shared between the PREWHERE
        /// DAG and the index filter DAG via ColumnSet: if we built non-ordered sets for
        /// PREWHERE first, the set would be created without elements and KeyCondition would
        /// not be able to use it for index analysis.
        buildIndexes(
            indexes,
            index_filter_dag,
            data,
            getParts(),
            vector_search_parameters,
            top_k_filter_info,
            context,
            query_info,
            storage_snapshot->metadata,
            skip_partition_pruning);

        /// Build sets for PREWHERE and row_level_filter synchronously during applyFilters.
        /// PREWHERE is evaluated at the storage level during data reading, before the
        /// pipeline-level CreatingSetsStep has a chance to execute. Although CreatingSetsStep
        /// uses DelayedPortsProcessor to ensure sets are built before the main query starts,
        /// there is a race condition: if a downstream processor (e.g. JoiningTransform with
        /// an empty right side) closes its inputs early, DelayedPortsProcessor may terminate
        /// the set-building pipeline before the set is ready.
        /// Building sets synchronously here eliminates this race condition entirely.
        if (query_info.prewhere_info)
            VirtualColumnUtils::buildSetsForDAG(query_info.prewhere_info->prewhere_actions, context, keepSetElementsForParallelReplicas(context));
        if (query_info.row_level_filter)
            VirtualColumnUtils::buildSetsForDAG(query_info.row_level_filter->actions, context, keepSetElementsForParallelReplicas(context));
    }
}

bool ReadFromMergeTree::filterDependsOnNonDeterministicVirtuals(const VirtualColumnsDescription & virtuals, const SelectQueryInfo & query_info_)
{
    auto dag_has_input = [&](const ActionsDAG & dag)
    {
        for (const auto * input : dag.getInputs())
        {
            const auto * column = virtuals.tryGetDescription(input->result_name, VirtualsKind::All, VirtualsMaterializationPlace::All);
            if (column && !column->deterministic)
                return true;
        }
        return false;
    };

    if (query_info_.filter_actions_dag && dag_has_input(*query_info_.filter_actions_dag))
        return true;
    if (query_info_.prewhere_info && dag_has_input(query_info_.prewhere_info->prewhere_actions))
        return true;
    return false;
}

using PartsRangesMap = UnorderedMapWithMemoryTracking<std::string, const RangesInDataPart *>;
/// Same as filterPartsByPrimaryKeyAndSkipIndexes(), but accept part names and parts map to transform parts names to parts
/// Used for distributed index analysis
static IndexAnalysisPartsRanges filterPartsNamesByPrimaryKeyAndSkipIndexes(MergeTreeDataSelectExecutor::IndexAnalysisContext & filter_context, PartsRangesMap & parts_ranges_map, const PartNameViews & parts_to_analyze)
{
    /// Resolve part names to RangesInDataParts
    RangesInDataParts parts_ranges_to_analyze;
    for (const auto & part : parts_to_analyze)
        parts_ranges_to_analyze.push_back(*parts_ranges_map.at(std::string(part)));

    ReadFromMergeTree::IndexStats ignore_stats;
    auto parts_ranges_res = MergeTreeDataSelectExecutor::filterPartsByPrimaryKeyAndSkipIndexes(filter_context, parts_ranges_to_analyze, ignore_stats);

    UnorderedSetWithMemoryTracking<std::string_view> processed_parts;

    /// Convert RangesInDataParts to IndexAnalysisPartsRanges
    IndexAnalysisPartsRanges res;
    for (const auto & part_ranges : parts_ranges_res)
    {
        const auto & part_name = part_ranges.data_part->name;
        res[part_name].insert(res[part_name].end(), part_ranges.ranges.begin(), part_ranges.ranges.end());
    }

    /// Add empty parts back, to take it into account in "Parts send"
    for (const auto & part_name : parts_to_analyze)
    {
        if (processed_parts.contains(part_name))
            continue;
        res.emplace(part_name, MarkRanges{});
    }

    return res;
}

ReadFromMergeTree::AnalysisResultPtr ReadFromMergeTree::selectRangesToRead(
    const RangesInDataParts & parts,
    MergeTreeData::MutationsSnapshotPtr mutations_snapshot,
    const std::optional<VectorSearchParameters> & vector_search_parameters,
    const std::optional<TopKFilterInfo> & top_k_filter_info,
    const StorageMetadataPtr & metadata_snapshot,
    const SelectQueryInfo & query_info_,
    ContextPtr context_,
    size_t num_streams,
    PartitionIdToMaxBlockPtr max_block_numbers_to_read,
    const MergeTreeData & data,
    const MergeTreeSettingsPtr & data_settings_,
    const Names & all_column_names,
    LoggerPtr log,
    std::optional<Indexes> & indexes,
    const IndexReadTasks & index_read_tasks,
    bool find_exact_ranges,
    bool is_parallel_reading_from_replicas_,
    bool allow_query_condition_cache_,
    bool allow_top_k_prewhere_query_condition_cache_,
    bool supports_skip_indexes_on_data_read,
    bool check_row_limits,
    bool skip_ranges_analysis,
    bool report_index_usage,
    bool stop_at_first_match,
    bool index_analysis_already_done)
{
    ProfileEvents::increment(ProfileEvents::IndexAnalysisRounds);

    AnalysisResult result;
    RangesInDataParts res_parts;
    const auto & settings = context_->getSettingsRef();

    size_t total_parts = parts.size();

    result.column_names_to_read = all_column_names;

    /// If there are only virtual columns in the query, you must request at least one non-virtual one.
    if (result.column_names_to_read.empty())
    {
        NamesAndTypesList available_real_columns = metadata_snapshot->getColumns().getAllPhysical();
        result.column_names_to_read.push_back(ExpressionActions::getSmallestColumn(available_real_columns).name);
    }

    // Build and check if primary key is used when necessary
    const auto & primary_key = metadata_snapshot->getPrimaryKey();
    const Names & primary_key_column_names = primary_key.column_names;

    if (!indexes)
        buildIndexes(
            indexes,
            query_info_.filter_actions_dag.get(),
            data,
            parts,
            vector_search_parameters,
            top_k_filter_info,
            context_,
            query_info_,
            metadata_snapshot);

    NameSet indexes_column_names;
    /// We need not only PK columns, but source columns for this PK calculation as well
    if (auto required_columns = primary_key.expression->getRequiredColumns(); !required_columns.empty())
        indexes_column_names.insert(required_columns.begin(), required_columns.end());
    for (const auto & skip_index : indexes->skip_indexes.useful_indices)
    {
        const auto & skip_index_required_columns = skip_index.index->getColumnsRequiredForIndexCalc();
        indexes_column_names.insert(skip_index_required_columns.begin(), skip_index_required_columns.end());
    }

    indexes->use_skip_indexes_on_data_read = supports_skip_indexes_on_data_read;
    if (indexes->part_values && indexes->part_values->empty())
    {
        result.has_exact_ranges = true;
        return std::make_shared<AnalysisResult>(std::move(result));
    }

    /// The data parts written before the keys were changed by ALTER have the primary index for a previous primary key,
    /// and it is analyzed with a condition of its own (see `buildIndexes`). So the primary index is used if some
    /// of the parts to read can use it: a part with the keys of the table needs the filter to constrain the primary key
    /// of the table, and a part with previous keys needs it to constrain the primary key of that part.
    /// It does not have to help for every part. But the parts to read are known only after the pruning by partition:
    /// a part that is not read does not count. So it is decided below, after `filterParts`,
    /// unless the filter constrains none of these keys.
    const bool is_primary_key_of_table_used = !indexes->key_condition->generateUnsubstituted().alwaysUnknownOrTrue();
    const bool is_some_previous_primary_key_used
        = std::ranges::any_of(indexes->key_conditions_for_previous_sorting_keys, [](const auto & version_and_condition)
        {
            return !version_and_condition.second.key_condition->generateUnsubstituted().alwaysUnknownOrTrue();
        });

    if (!is_primary_key_of_table_used && !is_some_previous_primary_key_used && context_->forcesPrimaryKey())
    {
        throw Exception(ErrorCodes::INDEX_NOT_USED,
            "Primary key ({}) is not used and setting 'force_primary_key' is set",
            fmt::join(primary_key_column_names, ", "));
    }

    LOG_DEBUG(log, "Key condition: {}", indexes->key_condition->generateUnsubstituted().toString());

    if (indexes->part_offset_condition)
        LOG_DEBUG(log, "Part offset condition: {}", indexes->part_offset_condition->generateUnsubstituted().toString());

    if (indexes->total_offset_condition)
        LOG_DEBUG(log, "Total offset condition: {}", indexes->total_offset_condition->generateUnsubstituted().toString());

    if (indexes->key_condition->generateUnsubstituted().alwaysFalse())
    {
        /// No part is read, and the condition on the primary key of the table is what tells it.
        result.pk_condition_useful = true;
        ProfileEvents::increment(ProfileEvents::SelectQueriesWithPrimaryKeyUsage);
        result.has_exact_ranges = true;
        return std::make_shared<AnalysisResult>(std::move(result));
    }

    size_t total_marks_pk = 0;
    size_t parts_before_pk = 0;
    bool add_index_stat_row_for_pk_expand = false;

    res_parts = MergeTreeDataSelectExecutor::filterParts(
        parts,
        *indexes,
        metadata_snapshot,
        data,
        context_,
        max_block_numbers_to_read.get(),
        log,
        result.index_stats);

    {
        const UInt32 sorting_key_version = metadata_snapshot->getSortingKeyVersion();
        const auto can_use_primary_index = [&](const auto & part)
        {
            const UInt32 version = part.data_part->getSortingKeyVersion();
            if (version == sorting_key_version)
                return is_primary_key_of_table_used;

            const auto it = indexes->key_conditions_for_previous_sorting_keys.find(version);
            return it != indexes->key_conditions_for_previous_sorting_keys.end()
                && !it->second.key_condition->generateUnsubstituted().alwaysUnknownOrTrue();
        };

        /// Without parts with previous keys among the parts to read (also when nothing is left to read),
        /// the condition on the primary key of the table decides, as it does for a table whose keys were never changed.
        const bool has_parts_with_previous_keys = std::ranges::any_of(
            res_parts, [&](const auto & part) { return part.data_part->getSortingKeyVersion() != sorting_key_version; });
        const bool is_primary_key_used
            = has_parts_with_previous_keys ? std::ranges::any_of(res_parts, can_use_primary_index) : is_primary_key_of_table_used;

        if (is_primary_key_used)
        {
            result.pk_condition_useful = true;
            ProfileEvents::increment(ProfileEvents::SelectQueriesWithPrimaryKeyUsage);
        }
        else if (context_->forcesPrimaryKey())
        {
            throw Exception(ErrorCodes::INDEX_NOT_USED,
                "Primary key ({}) is not used and setting 'force_primary_key' is set",
                fmt::join(primary_key_column_names, ", "));
        }
    }

    /// the estimation passes prune the same parts again on their own, only the index analysis counts
    if (report_index_usage)
        ProfileEvents::increment(ProfileEvents::GranulesDroppedByPartitionKey,
            result.index_stats.front().num_granules_after - result.index_stats.back().num_granules_after);

    /// Loading statistics costs a few reads per part, which is more than a small read that pruning by
    /// statistics could save, so parts are pruned by statistics only if the primary key leaves enough marks.
    res_parts = MergeTreeDataSelectExecutor::filterPartsByStatistics(
        res_parts, metadata_snapshot, query_info_, mutations_snapshot, indexes->key_condition,
        settings[Setting::min_marks_per_part_to_load_statistics], context_, log, result.index_stats,
        /*deferred_parts=*/nullptr, /*deferred_statistics_columns=*/nullptr, indexes->primary_key_probe_cache.get());

    result.sampling = MergeTreeDataSelectExecutor::getSampling(
        query_info_,
        res_parts,
        indexes->key_condition,
        indexes->key_conditions_for_previous_sorting_keys,
        data,
        metadata_snapshot,
        context_,
        log);

    if (result.sampling.read_nothing)
    {
        result.has_exact_ranges = true;
        return std::make_shared<AnalysisResult>(std::move(result));
    }

    for (const auto & part : res_parts)
        total_marks_pk += part.data_part->index_granularity->getMarksCountWithoutFinal();
    parts_before_pk = res_parts.size();

    /// Before the query condition cache below, which records the ranges missing from the selection as not matching.
    if (skip_ranges_analysis)
    {
        if (indexes->use_skip_indexes)
            MergeTreeDataSelectExecutor::checkForcedSkipIndexes(indexes->skip_indexes, data, context_);
        LOG_DEBUG(log, "Skipping the analysis of ranges to read: the query takes no row from this read");
        result.total_parts = total_parts;
        result.parts_before_pk = parts_before_pk;
        result.total_marks_pk = total_marks_pk;
        return std::make_shared<AnalysisResult>(std::move(result));
    }


    /// Check if we have projections or exact-range analysis, as that can determine whether we fail
    /// during reading parts or analyze projection / exact-count candidates to serve the query more
    /// efficiently.  When find_exact_ranges is true the caller (optimizeUseAggregateProjection) can
    /// compute exact counts from the primary key without reading data, so the max_rows_to_read limit
    /// on the full table scan should not cause an immediate failure.
    bool projection_parts_exist = std::any_of(res_parts.begin(), res_parts.end(), [](const auto & part) { return part.data_part->isProjectionPart(); });
    bool has_projections = metadata_snapshot->hasProjections() || projection_parts_exist || find_exact_ranges;
    bool support_projection_optimization = settings[Setting::parallel_replicas_support_projection] && (has_projections || find_exact_ranges);

    auto reader_settings = MergeTreeReaderSettings::createForQuery(context_, *data_settings_, query_info_);
    if (!allow_query_condition_cache_)
        reader_settings.use_query_condition_cache = false;

    /// TODO(unique-key): unique-key multi-versioned bitmap is conflicted with the single-versioned query-condition cache
    const bool table_has_unique_key = metadata_snapshot->hasUniqueKey();
    if (table_has_unique_key)
        reader_settings.use_query_condition_cache = false;

    const bool filter_depends_on_non_deterministic_virtuals = filterDependsOnNonDeterministicVirtuals(metadata_snapshot->virtuals, query_info_);
    if (filter_depends_on_non_deterministic_virtuals)
        reader_settings.use_query_condition_cache = false;

    /// Mirrors the read side in `filterPartsByQueryConditionCache`: while an alter or metadata mutation
    /// is pending for any of the parts, a read returns values the part name does not describe, so do
    /// not record them. Finished mutations kept in the snapshot do not count.
    if (MergeTreeDataSelectExecutor::hasPendingAlterOrMetadataMutations(parts, mutations_snapshot))
        reader_settings.use_query_condition_cache = false;

    MergeTreeDataSelectExecutor::IndexAnalysisContext filter_context
    {
        .data = data,
        .metadata_snapshot = metadata_snapshot,
        .mutations_snapshot = mutations_snapshot,
        .query_info = query_info_,
        .context = context_,
        .indexes = *indexes,
        .index_read_tasks = index_read_tasks,
        .top_k_filter_info = top_k_filter_info,
        .reader_settings = reader_settings,
        .log = log,
        .num_streams = num_streams,
        .find_exact_ranges = find_exact_ranges,
        .is_parallel_reading_from_replicas = is_parallel_reading_from_replicas_,
        .has_projections = has_projections,
        .check_row_limits = check_row_limits,
        .report_index_usage = report_index_usage,
        .stop_at_first_match = stop_at_first_match,
        .result = result,
    };

    /// Only a read the coordinator actually drives may skip its own analysis, because the coordinator is
    /// what assigns its ranges, off the analysis done on the initiator. `canUseParallelReplicasOnFollower`
    /// alone does not say that: with plan-based parallel replicas the whole fragment is rebuilt on the
    /// follower from one shared context, so an uncoordinated read shipped in it - the broadcast side of a
    /// JOIN - answers `true` here as well, and skipping would leave it reading every mark with nobody to
    /// narrow it. Such a read has to analyze itself in any case: an analysis made on the initiator names
    /// the initiator's parts, which are not the parts this replica reads.
    /// The initiator must also run a local plan: without one nobody analyzes the indexes or checks the
    /// partition limit for the followers.
    const bool skip_index_analysis = context_->canUseParallelReplicasOnFollower() && is_parallel_reading_from_replicas_
        && ClusterProxy::canUseLocalPlanForParallelReplicas(context_)
        && settings[Setting::parallel_replicas_index_analysis_only_on_coordinator]
        /// If parallel replicas support projection optimization, selected_marks will be used to determine the optimal projection.
        && !support_projection_optimization;

    /// A distributed worker reads the marks the coordinator selected, after it had applied the query condition cache.
    if (!index_analysis_already_done && !table_has_unique_key && !filter_depends_on_non_deterministic_virtuals
        && allow_query_condition_cache_)
    {
        auto filter_by_query_condition_cache = [&](RangesInDataParts & parts_to_filter)
        {
            MergeTreeDataSelectExecutor::filterPartsByQueryConditionCache(
                parts_to_filter,
                query_info_,
                vector_search_parameters,
                top_k_filter_info,
                allow_top_k_prewhere_query_condition_cache_,
                result.sampling.use_sampling,
                mutations_snapshot,
                *indexes,
                context_,
                log);
        };

        /// The coordinator assigns ranges from the analysis of one replica, so this replica's cache has to be
        /// applied to them again at read time (see `QueryConditionCacheReadRangesRefiner`). A replica that skips
        /// its own analysis keeps whole parts, and only the refiner applies the filtered ranges: the coordinator takes
        /// only the part names from its announcement, and a part dropped from it would move its segments to other
        /// replicas, whose caches know nothing of it.
        /// A follower records them also for an analysis that is not of a parallel read itself: a projection candidate
        /// is analyzed by `MergeTreeDataSelectExecutor::estimateNumMarksToRead`, and the executed parallel read reuses it.
        if (is_parallel_reading_from_replicas_ || context_->canUseParallelReplicasOnFollower())
        {
            RangesInDataParts filtered_parts = res_parts;
            filter_by_query_condition_cache(filtered_parts);
            result.query_condition_cache_read_ranges
                = QueryConditionCacheReadRanges::create(res_parts, filtered_parts);
            if (!skip_index_analysis)
                res_parts = std::move(filtered_parts);
        }
        else
        {
            filter_by_query_condition_cache(res_parts);
        }
    }

    /// A distributed worker: the coordinator selected its marks with the same analysis the worker would run.
    if (index_analysis_already_done)
    {
        result.parts_with_ranges = std::move(res_parts);
    }
    else if (skip_index_analysis)
    {
        // Skip index analysis and return parts with all marks
        // The coordinator will choose ranges to read for workers based on index analysis on its side
        result.parts_with_ranges = std::move(res_parts);
        result.index_analysis_was_already_done_on_initiator = true;
    }
    else
    {
        auto get_indexes_size = [&]() -> size_t
        {
            size_t res = 0;
            for (const auto & part : res_parts)
            {
                res += part.data_part->getTotalSecondaryIndicesSize().data_uncompressed;
                res += part.data_part->getIndexSizeFromFile().data_uncompressed;
            }
            return res;
        };

        /// Note, use_skip_indexes_if_final_exact_mode requires complete PK, so we cannot apply distributed_index_analysis with it
        bool final_second_pass = indexes->use_skip_indexes_if_final_exact_mode;
        UInt64 distributed_index_analysis_min_parts_to_activate = (*data_settings_)[MergeTreeSetting::distributed_index_analysis_min_parts_to_activate];
        UInt64 distributed_index_analysis_min_indexes_bytes_to_activate = (*data_settings_)[MergeTreeSetting::distributed_index_analysis_min_indexes_bytes_to_activate];
        bool is_initial_query = context_->getClientInfo().query_kind == ClientInfo::QueryKind::INITIAL_QUERY;

        bool distributed_index_analysis_enabled = !final_second_pass
            /// Projection parts are identified only by the projection name, which is identical in every
            /// parent part, so per-part analysis results cannot be attributed back, and remote replicas
            /// resolve part names against the parent table. Analyze projection parts locally.
            && !projection_parts_exist
            /// The replicas analyze the whole filter, which `Graphite` FINAL must not prune by (see `buildIndexes`).
            && !(query_info_.isFinal() && data.merging_params.mode == MergeTreeData::MergingParams::Graphite)
            /// The replicas' analysis query is not FINAL, so they would use the skip indexes `use_skip_indexes_if_final = 0` disables.
            && !(query_info_.isFinal() && !settings[Setting::use_skip_indexes_if_final] && settings[Setting::use_skip_indexes]
                && !metadata_snapshot->getSecondaryIndices().empty())
            && settings[Setting::distributed_index_analysis]
            && (settings[Setting::distributed_index_analysis_for_non_shared_merge_tree] || data.isSharedStorage())
            && (total_parts >= distributed_index_analysis_min_parts_to_activate)
            && (!distributed_index_analysis_min_indexes_bytes_to_activate || get_indexes_size() >= distributed_index_analysis_min_indexes_bytes_to_activate)
            /// When `distributed_index_analysis_only_on_coordinator` is set, restrict distributed index analysis to the coordinator (initial query).
            /// Otherwise, subqueries in the predicate (e.g. `IN (SELECT ...)`) on follower replicas would each independently trigger distributed index analysis, causing O(N^2) queries.
            && (is_initial_query || !settings[Setting::distributed_index_analysis_only_on_coordinator])
            /// The replicas analyze the indexes with `mergeTreeAnalyzeIndexes`, which is refused for a user
            /// whose rows of the table are restricted by a row policy. Such a query analyzes the indexes locally.
            && !getEffectiveRowPolicyFilter(data, context_);

        /// The replicas' analysis query is not FINAL, so for a part with another version of the sorting key than the table has
        /// they would use its primary index even if its primary key is not inside the sorting key of the table, and the skip
        /// indexes (see `buildIndexes`). The version of a part can also be newer than the version of the table, if the part
        /// was fetched before this replica has applied the ALTER, so the parts are checked whatever keys the table had.
        if (distributed_index_analysis_enabled && query_info_.isFinal()
            && std::ranges::any_of(res_parts, [&](const auto & part)
            {
                return part.data_part->getSortingKeyVersion() != metadata_snapshot->getSortingKeyVersion();
            }))
            distributed_index_analysis_enabled = false;

        if (!distributed_index_analysis_enabled)
        {
            result.parts_with_ranges = MergeTreeDataSelectExecutor::filterPartsByPrimaryKeyAndSkipIndexes(filter_context, res_parts, result.index_stats);

            if (final_second_pass)
            {
                result.parts_with_ranges
                    = findPKRangesForFinalAfterSkipIndex(primary_key, metadata_snapshot->getSortingKey(), result.parts_with_ranges,
                        expandSkipIndexGranulesWithinPartition(data, *metadata_snapshot), log);
                add_index_stat_row_for_pk_expand = true;
            }
        }
        else
        {
            UnorderedMapWithMemoryTracking<std::string, const RangesInDataPart *> parts_ranges_map;
            for (const auto & part_ranges : res_parts)
                parts_ranges_map[part_ranges.data_part->name] = &part_ranges;

            LocalIndexAnalysisCallback local_index_analysis_callback = [&filter_context, &parts_ranges_map](const PartNameViews & parts_to_analyze) -> IndexAnalysisPartsRanges
            {
                return filterPartsNamesByPrimaryKeyAndSkipIndexes(filter_context, parts_ranges_map, parts_to_analyze);
            };

            DistributedIndexAnalysisPartsRanges distributed_index_analysis = distributedIndexAnalysisOnReplicas(data.getStorageID(),
                query_info_.filter_actions_dag.get(),
                result.sampling.filter_function,
                indexes_column_names,
                res_parts,
                vector_search_parameters,
                local_index_analysis_callback,
                context_);

            IndexAnalysisPartsRanges analyzed_parts_ranges;

            /// Index stats
            {
                VectorWithMemoryTracking<DistributedIndexStat> distributed_index_stats;

                size_t received_granules = 0;
                size_t received_parts = 0;
                for (auto & [replica_address, parts_on_replica] : distributed_index_analysis)
                {
                    size_t replica_granules_received = 0;
                    for (const auto & [_, marks] : parts_on_replica)
                        replica_granules_received += marks.getNumberOfMarks();

                    size_t replica_granules_send = 0;
                    for (const auto & [part, _] : parts_on_replica)
                        replica_granules_send += parts_ranges_map.at(std::string(part))->getMarksCount();

                    size_t num_parts_send = parts_on_replica.size();
                    std::erase_if(parts_on_replica, [&](const auto & ranges) { return ranges.second.empty(); });

                    distributed_index_stats.emplace_back(DistributedIndexStat{
                        .address = replica_address,
                        .num_parts_send = num_parts_send,
                        .num_parts_received = parts_on_replica.size(),
                        .num_granules_send = replica_granules_send,
                        .num_granules_received = replica_granules_received,
                    });

                    received_granules += replica_granules_received;
                    received_parts += parts_on_replica.size();

                    analyzed_parts_ranges.insert_range(std::move(parts_on_replica));
                }

                auto index_description = indexes->key_condition->generateUnsubstituted().getDescription();
                result.index_stats.emplace_back(IndexStat{
                    .type = IndexType::PrimaryKey,
                    .condition = index_description.condition,
                    .used_keys = index_description.used_keys,
                    .num_parts_after = received_parts,
                    .num_granules_after = received_granules,
                    .distributed = std::move(distributed_index_stats),
                });
            }

            LOG_DEBUG(log, "Received parts ranges for {} parts via distributed index analysis", analyzed_parts_ranges.size());

            RangesInDataParts result_parts_ranges;
            for (const auto & [part_name, ranges] : analyzed_parts_ranges)
            {
                auto part_range_info = *parts_ranges_map.at(part_name);
                /// Note: part_range_info.ranges may have been split by Query Condition Cache,
                /// so we cannot assert ranges.size() == 1 here.
                chassert(part_range_info.exact_ranges.empty());

                part_range_info.ranges = ranges;
                result_parts_ranges.push_back(part_range_info);
            }

            /// Parts should be sorted by part_index_in_query for Query Condition Cache
            std::sort(result_parts_ranges.begin(), result_parts_ranges.end(),
                [](const auto & a, const auto & b) { return a.part_index_in_query < b.part_index_in_query; });

            result.parts_with_ranges = std::move(result_parts_ranges);
        }

        std::optional<size_t> condition_hash;
        if (reader_settings.use_query_condition_cache && query_info_.filter_actions_dag && !query_info_.isFinal()
                && !vector_search_parameters.has_value() /// Vector search filters through the ORDER BY, so excluded ranges are not described by the WHERE DAG hash alone.
                && !result.sampling.use_sampling)        /// SAMPLE-ing narrows the marks too, but the query condition cache cache key encodes only the WHERE predicate.
                                                         /// Avoid that SAMPLE-narrowed entries poison the cache (later non-SAMPLE-ing queries would return wrong results).
        {
            const auto & outputs = query_info_.filter_actions_dag->getOutputs();
            /// The query condition cache for `ORDER BY ... LIMIT N` (TopK) reads is gated behind the
            /// `use_query_condition_cache_for_top_k` setting (enabled by default). When it is off, do
            /// not record index-analysis exclusions for TopK reads: their excluded ranges include marks
            /// dropped by the running `__topKFilter` threshold, which is not sound to store in the
            /// (threshold-oblivious) QCC. When it is on, salt the key with the TopK plan parameters so
            /// only the same plan reuses them (mirrors the write path in `updateQueryConditionCache`).
            const bool skip_top_k = top_k_filter_info && !settings[Setting::use_query_condition_cache_for_top_k];
            if (outputs.size() == 1 && !skip_top_k)
            {
                std::optional<size_t> hash;
                if (isDeterministicAllowingTopKFilter(outputs.front()))
                {
                    hash = outputs.front()->getHash();
                }
                else if (settings[Setting::use_query_condition_cache_for_time_conditions] && !top_k_filter_info)
                {
                    /// A condition involving the current time can be cached under the deterministic
                    /// condition derived by rounding its time constants onto a grid (issue #115504).
                    /// This is a write side, so the derived condition must *strengthen* the original
                    /// one: index analysis proved that no rows of the excluded granules match the
                    /// condition, hence none match the (stricter) derived condition either.
                    /// Not for TopK reads, see `deriveDeterministicTimeCondition`.
                    if (auto derived = deriveDeterministicTimeCondition(
                            outputs.front(),
                            TimeConditionRounding::Strengthen,
                            static_cast<double>(settings[Setting::query_condition_cache_time_condition_grid_factor]),
                            time(nullptr)))
                        hash = derived->hash;
                }

                if (hash)
                {
                    *hash = queryConditionCacheHash(*hash, reader_settings.query_condition_cache_settings_salt);
                    if (top_k_filter_info)
                        boost::hash_combine(*hash, top_k_filter_info->condition_hash);
                    condition_hash = hash;
                }
            }
        }

        /// Fill query condition cache with ranges excluded by index analysis.
        if (condition_hash)
        {
            RangesInDataParts remaining;

            auto it_parts = res_parts.begin();
            auto it_result = result.parts_with_ranges.begin();

            while (it_parts != res_parts.end())
            {
                if (it_result != result.parts_with_ranges.end() && it_parts->part_index_in_query == it_result->part_index_in_query)
                {
                    auto & full_ranges = it_parts->ranges;
                    const auto & kept_ranges = it_result->ranges;

                    MarkRanges diff_ranges;

                    auto * it_full = full_ranges.begin();
                    const auto * it_kept = kept_ranges.begin();

                    while (it_full != full_ranges.end())
                    {
                        if (it_kept == kept_ranges.end() || it_full->end <= it_kept->begin)
                        {
                            /// full range is completely before kept range, keep it
                            diff_ranges.push_back(*it_full);
                            ++it_full;
                        }
                        else if (it_full->begin >= it_kept->end)
                        {
                            /// full range is completely after kept range, move to next kept
                            ++it_kept;
                        }
                        else
                        {
                            /// overlap, need to slice
                            if (it_full->begin < it_kept->begin)
                                diff_ranges.push_back({it_full->begin, it_kept->begin});

                            if (it_full->end > it_kept->end)
                            {
                                /// adjust full range and check next kept range
                                *it_full = {it_kept->end, it_full->end};
                                ++it_kept;
                            }
                            else
                            {
                                /// fully covered or trimmed
                                ++it_full;
                            }
                        }
                    }

                    if (!diff_ranges.empty())
                    {
                        remaining.emplace_back(
                            it_parts->data_part,
                            it_parts->parent_part,
                            it_parts->part_index_in_query,
                            it_parts->part_starting_offset_in_query,
                            std::move(diff_ranges),
                            it_parts->read_hints);
                    }

                    ++it_parts;
                    ++it_result;
                }
                else
                {
                    /// part was erased entirely, keep it whole
                    remaining.push_back(*it_parts);
                    ++it_parts;
                }
            }

            auto query_condition_cache = Context::getGlobalContextInstance()->getQueryConditionCache();
            const auto * output = query_info_.filter_actions_dag->getOutputs().front();
            /// These exclusions come from skip-index (and primary-key) analysis, which can diverge
            /// from the row-level predicate (e.g. a text index with a preprocessor). Store them
            /// under a key salted with the effective skip-index profile so that only a query that
            /// ran the same set of indexes consults them; a query that disabled skip indexes (or
            /// ignored an index) reads its own profile's key and is not poisoned. See issue #108519.
            const UInt64 profiled_condition_hash = MergeTreeDataSelectExecutor::getSkipIndexProfiledConditionHash(
                *condition_hash, *indexes, settings[Setting::distributed_index_analysis]);
            for (const auto & remaining_ranges : remaining)
            {
                const auto & data_part = remaining_ranges.data_part;
                String part_name = data_part->isProjectionPart() ? fmt::format("{}:{}", data_part->getParentPartName(), data_part->name)
                                                                 : data_part->name;
                query_condition_cache->write(
                    data_part->storage.getStorageID().uuid,
                    part_name,
                    profiled_condition_hash,
                    output->result_name,
                    remaining_ranges.ranges,
                    data_part->index_granularity->getMarksCount(),
                    data_part->index_granularity->hasFinalMark());
            }
        }
    }

    size_t sum_marks_pk = total_marks_pk;
    for (const auto & stat : result.index_stats)
        if (stat.type == IndexType::PrimaryKey)
            sum_marks_pk = stat.num_granules_after;

    size_t sum_marks = 0;
    size_t sum_ranges = 0;
    size_t sum_rows = 0;

    for (const auto & part : result.parts_with_ranges)
    {
        sum_ranges += part.ranges.size();
        sum_marks += part.getMarksCount();
        sum_rows += part.getRowsCount();
    }

    if (add_index_stat_row_for_pk_expand)
    {
        result.index_stats.emplace_back(ReadFromMergeTree::IndexStat{
            .type = ReadFromMergeTree::IndexType::PrimaryKeyExpand,
            .description = "Selects all granules that intersect by PK values with the previous skip indexes selection",
            .num_parts_after = result.parts_with_ranges.size(),
            .num_granules_after = sum_marks});
    }

    result.total_parts = total_parts;
    result.parts_before_pk = parts_before_pk;
    result.selected_parts = result.parts_with_ranges.size();
    result.selected_ranges = sum_ranges;
    result.selected_marks = sum_marks;
    result.selected_marks_pk = sum_marks_pk;
    result.total_marks_pk = total_marks_pk;
    result.selected_rows = sum_rows;
    result.has_exact_ranges = result.selected_parts == 0 || find_exact_ranges;

    if (query_info_.input_order_info)
        result.read_type = (query_info_.input_order_info->direction > 0)
            ? ReadType::InOrder
            : ReadType::InReverseOrder;

    /// A read that needs no column reads the column cheapest on disk, as the planner chooses it.
    /// The table's column sizes do not describe projection parts.
    if (all_column_names.empty() && !result.parts_with_ranges.empty() && !projection_parts_exist)
        result.column_names_to_read = {ExpressionActions::getCheapestColumnToRead(
            metadata_snapshot->getColumns().getAllPhysical(), data.getColumnSizes()).name};

    result.has_parts_with_previous_sorting_key = hasPartsWithAnotherSortingKeyVersion(result.parts_with_ranges, *metadata_snapshot);
    if (result.has_parts_with_previous_sorting_key)
        result.sorted_prefix_size_of_sorting_key = getSortedPrefixSizeOfSortingKeyOf(result.parts_with_ranges, metadata_snapshot);

    return std::make_shared<AnalysisResult>(std::move(result));
}

int ReadFromMergeTree::getSortDirection() const
{
    if (query_info.input_order_info)
        return query_info.input_order_info->direction;

    return 1;
}

void ReadFromMergeTree::updateSortDescription()
{
    result_sort_description = getSortDescriptionForOutputHeader(
        output_header,
        storage_snapshot->metadata->getSortingKeyColumns(),
        storage_snapshot->metadata->getSortingKeyReverseFlags(),
        getSortDirection(),
        query_info.input_order_info,
        query_info.row_level_filter,
        query_info.prewhere_info,
        enable_vertical_final);
}

String ReadFromMergeTree::getParallelReplicasStreamId() const
{
    /// A read through a table function may read a storage whose name is local to each server: the target of
    /// a `TimeSeries` table is named after a UUID the server assigned. Replicas that announced it under that
    /// name would get a coordinator each and read everything, so it goes by the identity of its source.
    /// A read shipped in a plan fragment names the storage itself, which a replica without it cannot read.
    const auto * table_function_node
        = !query_info.parallel_replicas_coordinated_under_storage_name && query_info.table_expression ? query_info.table_expression->as<TableFunctionNode>() : nullptr;
    if (table_function_node)
    {
        if (const auto & read_id = table_function_node->getParallelReplicasReadID())
            return *read_id;
    }

    return data.getStorageID().getFullTableName() + query_info.parallel_replicas_read_suffix;
}

void ReadFromMergeTree::setParallelReplicasReadSuffix(size_t read_number)
{
    query_info.parallel_replicas_read_suffix = fmt::format("#read_{}", read_number);
}

size_t ReadFromMergeTree::getReplicasCountForParallelReading()
{
    if (!replicas_count_for_parallel_reading)
        replicas_count_for_parallel_reading
            = ClusterProxy::getReplicasCountForParallelReplicas(context, context->getClusterForParallelReplicas());
    return *replicas_count_for_parallel_reading;
}

bool ReadFromMergeTree::isParallelReplicasLocalPlanForInitiator() const
{
    return is_parallel_reading_from_replicas
        && ClusterProxy::canUseLocalPlanForParallelReplicas(context)
        && context->canUseParallelReplicasOnInitiator();
}

bool ReadFromMergeTree::isParallelReplicasLocalPlanForFollower() const
{
    return is_parallel_reading_from_replicas
        && ClusterProxy::canUseLocalPlanForParallelReplicas(context)
        && context->canUseParallelReplicasOnFollower();
}

bool ReadFromMergeTree::canReadInReverseOrder() const
{
    /// Reading in reverse order flips which row of a group with equal keys FINAL selects. Only the
    /// Replacing algorithm compensates for that (see `ReplacingSortedAlgorithm`).
    return !query_info.isFinal()
        || (data.merging_params.mode == MergeTreeData::MergingParams::Replacing
            && context->getSettingsRef()[Setting::optimize_read_in_reverse_order_final]);
}

bool ReadFromMergeTree::canReadInOrderWithPrefix(size_t prefix_size) const
{
    return prefix_size <= storage_snapshot->metadata->getSortingKey().column_names.size();
}

bool ReadFromMergeTree::requestReadingInOrder(size_t prefix_size, int direction, size_t read_limit, size_t query_limit)
{
    /// if direction is not set, use current one
    if (!direction)
        direction = getSortDirection();

    if (direction != 1 && !canReadInReverseOrder())
        return false;

    /// The parts written before the sorting key was changed by ALTER can be sorted by a previous sorting key only.
    /// Such a part is still sorted by the leading columns that its key and the key of the table have in common,
    /// which is enough if the read needs no more columns of the key than that. Otherwise,
    /// reading them in order means sorting their rows (see `readInOrder`), which is not worth it by itself.
    /// But a read that is coordinated with other replicas has to make the same decision as they do, whatever parts
    /// every one of them has: the coordination mode of parallel replicas is derived from it, and a distributed plan
    /// passes the order that the coordinator has chosen.
    const bool is_coordinated_with_other_replicas = is_parallel_reading_from_replicas || distributed_read_bucket_count > 0;
    if (!is_coordinated_with_other_replicas && prefix_size > getSortedPrefixSizeOfSortingKey())
    {
        /// Before the parts to read are chosen, the answer is about all the parts of the table, and the parts that
        /// are not sorted well enough can be pruned: for example, they are in a partition that the query does not read.
        /// So the parts are chosen now, as other optimizations of the plan do when they need them. It needs the filters
        /// of the query to be in the step already, which is so once the indexes are built (see `applyFilters`).
        if (analyzed_result_ptr || !indexes)
            return false;

        selectRangesToRead();
        if (prefix_size > getSortedPrefixSizeOfSortingKey())
            return false;
    }

    /// FINAL reads the parts with a previous version of the keys in its own way (see `spreadMarkRangesAmongStreamsFinal`):
    /// they cannot be compared with the others by their primary index, so every part gives one stream, and the streams
    /// are merged. The parts that are still sorted by the sorting key of the table are read in order there,
    /// so the result is in order as well, but only forward.
    if (!is_coordinated_with_other_replicas && direction != 1 && isQueryWithFinal() && hasPartsToReadWithPreviousSortingKey())
        return false;

    /// The prefix indexes this snapshot's sorting key: `getSortingKeyPrefixExpression` and the readers
    /// take its first `prefix_size` column names, which is out of bounds when the prefix is longer than the key.
    /// `ReadFromMerge::requestReadingInOrder` hands one prefix to the reads of all its children and asks
    /// `canReadInOrderWithPrefix` of every one of them first, so that none is switched when one refuses.
    if (!canReadInOrderWithPrefix(prefix_size))
        return false;

    /// Only a later request that WIDENS an already-established prefix (distinct/aggregation-in-order
    /// re-entering after ORDER BY) can strand a too-narrow virtual row conversion. The first,
    /// conversion-building request may legitimately be narrower than prefix_size (fixed middle key,
    /// e.g. WHERE b = 1 ORDER BY a, c on key (a, b, c)); dropping it there would defeat the
    /// optimization and, behind a join, re-enable the path the !uses_virtual_row guard blocks.
    const bool widened_over_previous_request
        = query_info.input_order_info && query_info.input_order_info->used_prefix_of_sorting_key_size < prefix_size;

    query_info.input_order_info = std::make_shared<InputOrderInfo>(SortDescription{}, prefix_size, direction, read_limit);
    query_task_size_limit = query_limit ? query_limit : read_limit;
    reader_settings.read_in_order = true;

    /// The conversion only produces its own leading sort columns; the extra merge columns of a
    /// widened re-request are default-filled by setVirtualRow, so the announced boundary is wrong.
    /// Drop the virtual row here: the merge then falls back to normal cross-part comparison.
    /// Coverage is the number of primary key columns the conversion reads, not the number of
    /// columns it outputs: constant ORDER BY columns are outputs backed by no key column.
    if (widened_over_previous_request && virtual_row_conversion
        && virtual_row_conversion->getRequiredColumnsWithTypes().size() < prefix_size)
        resetVirtualRowConversions();

    /// In case of read-in-order, don't create too many reading streams.
    /// Almost always we are reading from a single stream at a time because of merge sort.
    if (output_streams_limit)
        requested_num_streams = output_streams_limit;

    /// All *InOrder optimization rely on an assumption that output stream is sorted, but vertical FINAL breaks this rule
    /// Let prefer in-order optimization over vertical FINAL for now
    enable_vertical_final = false;

    updateSortDescription();

    /// Set correct read_type
    if (analyzed_result_ptr)
    {
        analyzed_result_ptr->read_type = (query_info.input_order_info->direction > 0)
            ? ReadType::InOrder
            : ReadType::InReverseOrder;
    }

    return true;
}

bool ReadFromMergeTree::setVirtualRowConversions(ActionsDAG virtual_row_conversion_)
{
    if (!context->getSettingsRef()[Setting::read_in_order_use_virtual_row])
        return false;

    if (isQueryWithFinal() && !canUseVirtualRowWithFinal())
        return false;

    /// A virtual row is built from the primary index of a part, as if it had the primary key of the table.
    if (hasPartsToReadWithPreviousSortingKey())
        return false;

    virtual_row_conversion = std::make_shared<ExpressionActions>(std::move(virtual_row_conversion_));
    return true;
}

bool ReadFromMergeTree::emitsVirtualRowPerBlock() const
{
    return virtual_row_conversion && context->getSettingsRef()[Setting::read_in_order_use_virtual_row_per_block];
}

bool ReadFromMergeTree::canUseVirtualRowWithFinal() const
{
    /// The virtual row of a `FINAL` merge announces the key its parts start from (see
    /// `spreadMarkRangesAmongStreamsFinal`). That bounds the output only for the engines that never
    /// emit a key below their inputs: `Graphite` rounds the time column down.
    switch (data.merging_params.mode)
    {
        case MergeTreeData::MergingParams::Replacing:
        case MergeTreeData::MergingParams::Collapsing:
        case MergeTreeData::MergingParams::VersionedCollapsing:
        case MergeTreeData::MergingParams::Summing:
        case MergeTreeData::MergingParams::Aggregating:
        case MergeTreeData::MergingParams::Coalescing:
            break;
        case MergeTreeData::MergingParams::Ordinary:
        case MergeTreeData::MergingParams::Graphite:
            return false;
    }

    /// The lanes of a parallel-replicas `FINAL` are laid out by the coordinator (see `buildDistributedFinalPipe`); not covered yet.
    if (is_parallel_reading_from_replicas)
        return false;

    return true;
}

bool ReadFromMergeTree::everyPartHasVirtualRowBound(bool read_in_reverse) const
{
    /// Without part filters or an existing analysis, checking bounds would load indexes of unrelated parts.
    if (!analyzed_result_ptr && !indexes)
        return false;

    const size_t num_key_columns = virtual_row_conversion->getRequiredColumnsWithTypes().size();
    for (const auto & part : getPartsForPrewhere(/*selectivity_estimator_columns=*/ nullptr).parts)
        if (!indexWithVirtualRowBound(*part.data_part, num_key_columns, read_in_reverse))
            return false;
    return true;
}

Block ReadFromMergeTree::makeVirtualRowHeader() const
{
    /// The leading primary key columns the conversions read: the merge downstream compares nothing else.
    const auto & primary_key = storage_snapshot->metadata->primary_key;
    const size_t num_columns = virtual_row_conversion->getRequiredColumnsWithTypes().size();

    ColumnsWithTypeAndName columns;
    columns.reserve(num_columns);
    for (size_t j = 0; j < num_columns; ++j)
        columns.push_back({primary_key.data_types[j]->createColumn(), primary_key.data_types[j], primary_key.column_names[j]});
    return Block(std::move(columns));
}


bool ReadFromMergeTree::readsInOrder() const
{
    return reader_settings.read_in_order;
}

void ReadFromMergeTree::updatePrewhereInfo(const PrewhereInfoPtr & prewhere_info_value)
{
    query_info.prewhere_info = prewhere_info_value;

    /// when PREWHERE is deferred after FINAL, a later rewrite must apply to the filter that actually runs
    if (isPrewhereDeferredAfterFinal())
        deferred_prewhere_info = prewhere_info_value;

    /// Build sets for the new PREWHERE synchronously. PREWHERE is evaluated at the
    /// storage level during data reading, before the pipeline-level CreatingSetsStep
    /// has a chance to execute. If a condition with IN (subquery) was moved to PREWHERE
    /// by optimizePrewhere after applyFilters already ran, the set would remain unbuilt
    /// and cause a "Not-ready Set" error.
    /// We must skip sets used in GLOBAL IN functions because ReadFromRemote needs to
    /// attach external tables to those sets before they are built. Building them here
    /// would cause "Trying to attach external table to a ready set" errors.
    /// Only build sets when applyFilters has already been called for this step (indicated by
    /// `indexes` being populated). The plan built by `considerEnablingParallelReplicas` for
    /// statistics collection runs `optimizePrewhere` without `optimizePrimaryKeyConditionAndLimit`,
    /// so `applyFilters` is skipped there and sets must not be built — the original plan's
    /// `CreatingSetsStep` (added later via `addStepsToBuildSets`) handles them. Building here
    /// would re-execute the IN-subquery and double-count its rows against `max_rows_to_read`.
    if (query_info.prewhere_info && indexes.has_value())
        VirtualColumnUtils::buildSetsForDAGExcludingGlobalIn(query_info.prewhere_info->prewhere_actions, context);

    output_header = std::make_shared<const Block>(MergeTreeSelectProcessor::transformHeader(
        storage_snapshot->getSampleBlockForColumns(all_column_names),
        query_info.row_level_filter,
        prewhere_info_value));

    updateSortDescription();
}

void ReadFromMergeTree::replaceVectorColumnWithDistanceColumn(const String & vector_column)
{
    if (isVectorColumnReplaced())
        throw Exception(ErrorCodes::ILLEGAL_COLUMN,
            "The `_distance` column is an internal virtual column of vector search and cannot be referenced directly in queries. "
            "Use the distance function (e.g. `L2Distance`, `cosineDistance`) in ORDER BY instead");

    /// Row-policy DAGs retain required table columns as direct passthrough outputs. The vector-column
    /// passthrough becomes invalid after replacing the physical column with `_distance`, while other
    /// outputs consuming the vector column make the no-rescoring rewrite inapplicable and are rejected
    /// by the caller. Remove this redundant output from both active and deferred row-policy DAGs.
    const auto remove_vector_column_passthrough = [&](const FilterDAGInfoPtr & filter)
    {
        if (!filter)
            return;

        String output_to_remove;
        for (const auto * output : filter->actions.getOutputs())
        {
            if (output->result_name == vector_column
                || (output->type == ActionsDAG::ActionType::ALIAS && output->children.at(0)->result_name == vector_column))
            {
                output_to_remove = output->result_name;
                break;
            }
        }

        if (!output_to_remove.empty())
        {
            filter->actions.removeUnusedResult(output_to_remove);
            filter->actions.removeUnusedActions();
        }
    };

    remove_vector_column_passthrough(query_info.row_level_filter);
    remove_vector_column_passthrough(deferred_row_level_filter);

    std::erase(all_column_names, vector_column);
    all_column_names.emplace_back("_distance");
    output_header = std::make_shared<const Block>(MergeTreeSelectProcessor::transformHeader(
        storage_snapshot->getSampleBlockForColumns(all_column_names),
        query_info.row_level_filter,
        query_info.prewhere_info));

    /// if analysis has already been done (like in optimization for projections),
    /// then update columns to read in analysis result
    if (analyzed_result_ptr)
        analyzed_result_ptr->column_names_to_read = all_column_names;
}

bool ReadFromMergeTree::isVectorColumnReplaced() const
{
    return std::ranges::find(all_column_names, "_distance") != all_column_names.end();
}

bool ReadFromMergeTree::isPartitionIndependentProcessingProfitable(ProcessorKind kind) const
{
    const auto & settings = context->getSettingsRef();

    std::string_view operation;
    std::string_view force_setting;
    std::string_view max_partitions_setting;
    UInt64 max_partitions = 0;
    switch (kind)
    {
        case ProcessorKind::Aggregation:
            operation = "aggregation";
            force_setting = "force_aggregate_partitions_independently";
            max_partitions_setting = "max_number_of_partitions_for_independent_aggregation";
            max_partitions = settings[Setting::max_number_of_partitions_for_independent_aggregation];
            break;
        case ProcessorKind::Distinct:
            operation = "DISTINCT";
            force_setting = "force_distinct_partitions_independently";
            max_partitions_setting = "max_number_of_partitions_for_independent_distinct";
            max_partitions = settings[Setting::max_number_of_partitions_for_independent_distinct];
            break;
        case ProcessorKind::Window:
            operation = "window functions";
            force_setting = "force_window_partitions_independently";
            max_partitions_setting = "max_number_of_partitions_for_independent_window";
            max_partitions = settings[Setting::max_number_of_partitions_for_independent_window];
            break;
    }

    const auto partitions_cnt = countPartitions(getParts());

    if (partitions_cnt == 1 || partitions_cnt < settings[Setting::max_threads] / 2)
    {
        LOG_TRACE(
            log,
            "Independent {} by partitions won't be used because there are too few of them: {}. You can set {} to suppress this check",
            operation,
            partitions_cnt,
            force_setting);
        return false;
    }

    if (partitions_cnt > max_partitions)
    {
        LOG_TRACE(
            log,
            "Independent {} by partitions won't be used because there are too many of them: {}. You can increase {} "
            "(current value is {}) or set {} to suppress this check",
            operation,
            partitions_cnt,
            max_partitions_setting,
            max_partitions,
            force_setting);
        return false;
    }

    UnorderedMapWithMemoryTracking<String, size_t> partition_rows;
    for (const auto & part : getParts())
        partition_rows[part.data_part->info.getPartitionId()] += part.data_part->rows_count;
    size_t sum_rows = 0;
    size_t max_rows = 0;
    for (const auto & [_, rows] : partition_rows)
    {
        sum_rows += rows;
        max_rows = std::max(max_rows, rows);
    }

    /// Merging shouldn't take more time than the per-stream pre-step in normal cases, and exec time is
    /// proportional to the amount of data. We assume exec time of independent processing is proportional
    /// to the maximum partition size, and of ordinary processing to (sum / threads) * 2 (pre-step + merge).
    const size_t avg_rows_in_partition = sum_rows / settings[Setting::max_threads];
    if (max_rows > avg_rows_in_partition * 2)
    {
        LOG_TRACE(
            log,
            "Independent {} by partitions won't be used because of too big skew in the number of rows between partitions. "
            "You can set {} to suppress this check",
            operation,
            force_setting);
        return false;
    }

    return true;
}

void ReadFromMergeTree::addReadColumn(const String & column)
{
    if (std::ranges::find(all_column_names, column) != all_column_names.end())
        return;

    all_column_names.emplace_back(column);

    /// A PREWHERE / row-level-filter ActionsDAG only outputs the columns it was built with, and `transformHeader` below
    /// runs the read header through it. A column added here after analysis (e.g. the `Quantize` companion subcolumns
    /// pulled in by the quantized-vector-search rewrite) is neither an input nor an output of those DAGs, so it would be
    /// dropped after PREWHERE and the rewrite would then fail to find it. Pass it through, mirroring
    /// `restorePrewhereInputs` but also for a column that is not yet an input of the DAG.
    const auto column_type = storage_snapshot->getSampleBlockForColumns({column}).getByName(column).type;
    auto pass_through_filter = [&](ActionsDAG & dag)
    {
        if (dag.tryFindInOutputs(column))
            return;
        for (const auto * input : dag.getInputs())
        {
            if (input->result_name == column)
            {
                dag.getOutputs().push_back(input);
                return;
            }
        }
        dag.getOutputs().push_back(&dag.addInput(column, column_type));
    };
    if (query_info.row_level_filter)
        pass_through_filter(query_info.row_level_filter->actions);
    if (query_info.prewhere_info)
        pass_through_filter(query_info.prewhere_info->prewhere_actions);

    output_header = std::make_shared<const Block>(MergeTreeSelectProcessor::transformHeader(
        storage_snapshot->getSampleBlockForColumns(all_column_names),
        query_info.row_level_filter,
        query_info.prewhere_info));

    /// If analysis has already been done (like in optimization for projections),
    /// then update columns to read in analysis result.
    if (analyzed_result_ptr)
        analyzed_result_ptr->column_names_to_read = all_column_names;
}

bool ReadFromMergeTree::requestOutputEachPartitionThroughSeparatePortForAggregation()
{
    if (isQueryWithFinal())
        return false;

    /// With parallel replicas we have to have only a single instance of `MergeTreeReadPoolParallelReplicas` per replica.
    /// With aggregation-by-partitions optimisation we might create a separate pool for each partition.
    if (is_parallel_reading_from_replicas)
        return false;

    if (!context->getSettingsRef()[Setting::force_aggregate_partitions_independently]
        && !isPartitionIndependentProcessingProfitable(ProcessorKind::Aggregation))
        return false;

    return output_each_partition_through_separate_port = true;
}

/// The LIMIT BY version is much more lenient than the GROUP BY / DISTINCT alternatives. The reason is
/// that ordinary LIMIT BY merges all incoming streams into one and the transform happens in a single
/// stream. Only simple cases are optimized, such as SELECT * FROM table [WHERE ...] LIMIT .. BY key; for
/// such cases the main cost is in LIMIT BY, so any parallelism at all in LIMIT BY is a win.
bool ReadFromMergeTree::requestOutputEachPartitionThroughSeparatePortForLimitBy()
{
    if (isQueryWithFinal())
        return false;

    /// With parallel replicas we have to have only a single instance of `MergeTreeReadPoolParallelReplicas` per replica.
    /// With limit-by by partitions optimisation we might create a separate pool for each partition.
    if (is_parallel_reading_from_replicas)
        return false;

    /// This becomes no different from ordinary LIMIT BY which is single stream anyway.
    if (countPartitions(getParts()) == 1)
        return false;

    return output_each_partition_through_separate_port = true;
}

/// Like LIMIT BY, set building for `IN (subquery)` is lenient: the ordinary set fill merges all incoming
/// streams into one and hashes every row in a single `CreatingSetsTransform`. With per-partition streams
/// each partition is pre-deduplicated in parallel, so the single filling transform only sees unique rows;
/// any parallelism at all in the reduction is a win over the fully serial baseline. The one layout that
/// loses is heavy partition skew, checked below.
bool ReadFromMergeTree::requestOutputEachPartitionThroughSeparatePortForCreatingSet()
{
    if (isQueryWithFinal())
        return false;

    /// With parallel replicas we have to have only a single instance of `MergeTreeReadPoolParallelReplicas` per replica.
    /// With creating-set by partitions optimisation we might create a separate pool for each partition.
    if (is_parallel_reading_from_replicas)
        return false;

    /// This becomes no different from the ordinary set fill which is single stream anyway.
    if (countPartitions(getParts()) == 1)
        return false;

    if (!context->getSettingsRef()[Setting::force_creating_set_partitions_independently])
    {
        /// A dominant partition is deduplicated through a single stream and its single-threaded pass
        /// dominates the whole build, while the ordinary fill at least reads in parallel. What matters is
        /// skew, not the partition count: a balanced layout wins at any count (even two partitions halve
        /// the serial reduction), so unlike the aggregation/DISTINCT heuristic there is no lower bound on
        /// the number of partitions, and the threshold compares against the average partition rather than
        /// a `max_threads`-based share (the baseline is a serial fill whose cost does not scale with
        /// threads).
        UnorderedMapWithMemoryTracking<String, size_t> partition_rows;
        for (const auto & part : getParts())
            partition_rows[part.data_part->info.getPartitionId()] += part.data_part->rows_count;
        size_t sum_rows = 0;
        size_t max_rows = 0;
        for (const auto & [_, rows] : partition_rows)
        {
            sum_rows += rows;
            max_rows = std::max(max_rows, rows);
        }

        if (max_rows * partition_rows.size() > 2 * sum_rows)
        {
            LOG_TRACE(
                log,
                "Independent set creation by partitions won't be used because the largest partition holds more than twice "
                "the rows of the average partition. You can set force_creating_set_partitions_independently to suppress this check");
            return false;
        }
    }

    return output_each_partition_through_separate_port = true;
}

/// DISTINCT uses the same cost heuristic as GROUP BY. Similar to GROUP BY, the ordinary DISTINCT plan has
/// a parallel preliminary `DistinctTransform` per stream.
void ReadFromMergeTree::requestOutputEachPartitionThroughSeparatePortForDistinct()
{
    if (isQueryWithFinal())
        return;

    /// With parallel replicas we have to have only a single instance of `MergeTreeReadPoolParallelReplicas` per replica.
    /// With distinct-by-partitions optimisation we might create a separate pool for each partition.
    if (is_parallel_reading_from_replicas)
        return;

    if (!context->getSettingsRef()[Setting::force_distinct_partitions_independently]
        && !isPartitionIndependentProcessingProfitable(ProcessorKind::Distinct))
        return;

    output_each_partition_through_separate_port = true;
}

/// Window functions use the same cost heuristic as GROUP BY / DISTINCT: the ordinary plan is already
/// parallel (the input is scattered by the hash of the window `PARTITION BY` columns and every stream is
/// sorted and processed by its own window transform), so per-partition processing must provide comparable
/// parallelism (enough partitions, no dominant partition) to make skipping the scatter worthwhile.
bool ReadFromMergeTree::canOutputEachPartitionThroughSeparatePortForWindow() const
{
    if (isQueryWithFinal())
        return false;

    /// With parallel replicas we have to have only a single instance of `MergeTreeReadPoolParallelReplicas` per replica.
    /// With window-by-partitions optimisation we might create a separate pool for each partition.
    if (is_parallel_reading_from_replicas)
        return false;

    return context->getSettingsRef()[Setting::force_window_partitions_independently]
        || isPartitionIndependentProcessingProfitable(ProcessorKind::Window);
}

void ReadFromMergeTree::requestOutputEachPartitionThroughSeparatePortForWindow()
{
    if (canOutputEachPartitionThroughSeparatePortForWindow())
        output_each_partition_through_separate_port = true;
}

ReadFromMergeTree::AnalysisResult & ReadFromMergeTree::getAnalysisResultImpl() const
{
    if (!analyzed_result_ptr)
        analyzed_result_ptr = selectRangesToRead();

    return *analyzed_result_ptr;
}

bool ReadFromMergeTree::isQueryWithSampling() const
{
    if (context->getSettingsRef()[Setting::parallel_replicas_count] > 1 && data.supportsSampling())
        return true;

    return query_info.getSampleSizeRatio().has_value();
}

Pipe ReadFromMergeTree::spreadMarkRanges(
    RangesInDataParts && parts_with_ranges,
    const MergeTreeIndexBuildContextPtr & index_build_context,
    size_t num_streams,
    AnalysisResult & result,
    std::optional<ActionsDAG> & result_projection)
{
    const bool final = isQueryWithFinal();
    Names column_names_to_read = result.column_names_to_read;
    NameSet names(column_names_to_read.begin(), column_names_to_read.end());

    if (result.sampling.use_sampling)
    {
        NameSet sampling_columns;

        /// Add columns needed for `sample_by_ast` to `column_names_to_read`.
        for (const auto & column : result.sampling.filter_expression->getRequiredColumns().getNames())
        {
            if (names.emplace(column).second)
                column_names_to_read.push_back(column);

            sampling_columns.insert(column);
        }

        if (query_info.prewhere_info || query_info.row_level_filter)
            restorePrewhereInputs(query_info.row_level_filter.get(), query_info.prewhere_info.get(), sampling_columns);
    }

    if (final)
    {
        chassert(!is_parallel_reading_from_replicas);

        if (output_each_partition_through_separate_port)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Optimization isn't supposed to be used for queries with final");

        auto original_column_names = column_names_to_read;

        /// Add columns needed to calculate the sorting expression and the columns the merging transform reads.
        for (const auto & column : storage_snapshot->metadata->getColumnsRequiredForSortingKey())
        {
            if (names.emplace(column).second)
                column_names_to_read.push_back(column);
        }

        for (const auto & column : getMergingParamsColumns(data.merging_params))
        {
            if (names.emplace(column).second)
                column_names_to_read.push_back(column);
        }

        return spreadMarkRangesAmongStreamsFinal(
            std::move(parts_with_ranges),
            index_build_context,
            num_streams,
            original_column_names,
            column_names_to_read,
            result_projection);
    }

    /// `split_parts` is a static pre-split of the parts into primary-key layers made by
    /// `optimizeJoinByShards` for the single-node plan, where the join steps above consume one
    /// output port per layer. It must be ignored for a read coordinated across parallel replicas:
    /// automatic parallel replicas (`considerEnablingParallelReplicas`) reuses the single-node
    /// analysis for the replicas plan, whose fresh join does not expect layered output, and each
    /// layer would create its own reading pool announcing to the coordinator, which rejects the
    /// second announcement from the same replica with a "Duplicate announcement received" exception.
    if (!result.split_parts.layers.empty() && !is_parallel_reading_from_replicas)
        return readByLayers(
            result.parts_with_ranges,
            std::move(result.split_parts),
            index_build_context,
            column_names_to_read,
            query_info.input_order_info);

    if (query_info.input_order_info)
    {
        return spreadMarkRangesAmongStreamsWithOrder(
            std::move(parts_with_ranges),
            index_build_context,
            num_streams,
            column_names_to_read,
            result_projection,
            query_info.input_order_info);
    }

    return spreadMarkRangesAmongStreams(std::move(parts_with_ranges), index_build_context, num_streams, column_names_to_read);
}

Pipe ReadFromMergeTree::groupStreamsByPartition(
    AnalysisResult & result,
    const MergeTreeIndexBuildContextPtr & index_build_context,
    std::optional<ActionsDAG> & result_projection)
{
    auto && parts_with_ranges = std::move(result.parts_with_ranges);

    if (parts_with_ranges.empty())
        return {};

    const size_t partitions_cnt = std::max<size_t>(countPartitions(parts_with_ranges), 1);
    const size_t partitions_per_stream = std::max<size_t>(1, partitions_cnt / requested_num_streams);
    const size_t num_streams = std::max<size_t>(1, requested_num_streams / partitions_cnt);

    Pipes pipes;
    for (auto begin = parts_with_ranges.begin(), end = begin; end != parts_with_ranges.end(); begin = end)
    {
        for (size_t i = 0; i < partitions_per_stream; ++i)
            end = std::find_if(
                end,
                parts_with_ranges.end(),
                [&end](const auto & part) { return end->data_part->info.getPartitionId() != part.data_part->info.getPartitionId(); });

        RangesInDataParts partition_parts{std::make_move_iterator(begin), std::make_move_iterator(end)};

        pipes.emplace_back(
            spreadMarkRanges(std::move(partition_parts), index_build_context, num_streams, result, result_projection));
        if (!pipes.back().empty())
            pipes.back().resize(1);
    }

    return Pipe::unitePipes(std::move(pipes));
}

QueryPlanStepPtr ReadFromMergeTree::clone() const
{
    AnalysisResultPtr analysis_result_copy;
    if (analyzed_result_ptr)
        analysis_result_copy = std::make_shared<AnalysisResult>(*analyzed_result_ptr);

    /// Filter DAGs can be modified by optimizations.
    SelectQueryInfo query_info_copy = query_info;
    if (query_info_copy.prewhere_info)
        query_info_copy.prewhere_info = std::make_shared<PrewhereInfo>(query_info_copy.prewhere_info->clone());
    if (query_info_copy.row_level_filter)
    {
        auto row_level_filter_copy = std::make_shared<FilterDAGInfo>();
        row_level_filter_copy->actions = query_info_copy.row_level_filter->actions.clone();
        row_level_filter_copy->column_name = query_info_copy.row_level_filter->column_name;
        row_level_filter_copy->do_remove_column = query_info_copy.row_level_filter->do_remove_column;
        query_info_copy.row_level_filter = std::move(row_level_filter_copy);
    }

    auto cloned_step = std::make_unique<ReadFromMergeTree>(
        prepared_parts,
        mutations_snapshot,
        all_column_names,
        data,
        data_settings,
        query_info_copy,
        storage_snapshot,
        context,
        block_size.max_block_size_rows,
        requested_num_streams,
        max_block_numbers_to_read,
        log,
        std::move(analysis_result_copy),
        is_parallel_reading_from_replicas,
        all_ranges_callback,
        read_task_callback,
        number_of_current_replica);
    cloned_step->allow_query_condition_cache = allow_query_condition_cache;
    cloned_step->allow_top_k_prewhere_query_condition_cache = allow_top_k_prewhere_query_condition_cache;
    cloned_step->query_task_size_limit = query_task_size_limit;
    cloned_step->enable_vertical_final = enable_vertical_final;
    cloned_step->virtual_row_conversion = virtual_row_conversion;
    cloned_step->output_each_partition_through_separate_port = output_each_partition_through_separate_port;
    cloned_step->distributed_read_bucket_count = distributed_read_bucket_count;
    /// The coordinator-computed mark buckets and their per-task grouping; without them the
    /// fan-out has nothing to ship in the per-read bucket task parameters, and a FINAL read
    /// with several lanes per task would serialize misaligned lanes and lose rows.
    cloned_step->distributed_read_buckets = distributed_read_buckets;
    cloned_step->distributed_read_lanes_per_task = distributed_read_lanes_per_task;
    cloned_step->distributed_read_param_name = distributed_read_param_name;
    /// Filters deferred until after FINAL merging: losing them would apply the filter
    /// before deduplication and return rows a newer version should have replaced.
    if (deferred_row_level_filter)
    {
        auto deferred_row_level_filter_copy = std::make_shared<FilterDAGInfo>();
        deferred_row_level_filter_copy->actions = deferred_row_level_filter->actions.clone();
        deferred_row_level_filter_copy->column_name = deferred_row_level_filter->column_name;
        deferred_row_level_filter_copy->do_remove_column = deferred_row_level_filter->do_remove_column;
        cloned_step->deferred_row_level_filter = std::move(deferred_row_level_filter_copy);
    }
    cloned_step->deferred_prewhere_info = deferred_prewhere_info;
    /// Carry over the TopK marker: without it the clone would use the unsalted query condition cache key.
    /// It is copied rather than set with `setTopKColumn`, which would fold the part-set salt into `condition_hash` again.
    cloned_step->top_k_filter_info = top_k_filter_info;
    if (top_k_filter_info && top_k_filter_info->threshold_tracker)
        top_k_filter_info->threshold_tracker->setSharedByPlanCopies();
    /// Carry over the text-index read tasks for the same reason. `processAndOptimizeTextIndexFunctions`
    /// runs in the second optimization pass before `materializeQueryPlanReferences`, so a clone can
    /// already have a predicate rewritten to `__text_index_*` virtual columns; those columns are
    /// materialized only by this task map, and losing it makes the clone evaluate the rewritten filter
    /// without the index readers (`optimizeLazyFinal` copies the same map onto its synthetic reads).
    cloned_step->index_read_tasks = index_read_tasks;
    cloned_step->no_rows_needed = no_rows_needed;
    /// A copy that replaces this read puts its parts where the lazy read of this one reads them from.
    cloned_step->shareLazyReadOf(*this);
    /// Plan-based parallel replicas clone the subtree to ship a fragment, and the fragment's local plan is
    /// optimized with `enable_join_runtime_filters = false` (the filters are already in it), so the
    /// optimization that attaches these descriptors does not run there and cannot put them back.
    cloned_step->copyJoinRuntimeFilterIndexAnalysisDescriptors(*this);
    cloned_step->setStepDescription(*this);
    return cloned_step;
}

/// Whether the read fills the column of storage from its default in some of `parts`, as the reader sees a part: where the
/// part lacks the column, or holds it as `Nullable` while the table does not. A pending `RENAME COLUMN` leaves the old
/// name in a part, and a pending `DROP COLUMN` leaves stale data, which the reader does not read - that of a column
/// dropped and added again. Before the analysis of ranges, `parts` has the parts it would leave out as well, so the
/// defaults of their missing columns are looked at too. Looking at a default does not need the privileges its functions
/// need: they are checked only when an expression is built (see `IFunctionOverloadResolver::checkAccessOnBuild`).
static bool isFilledFromDefaultInSomePart(
    const String & column_name,
    const RangesInDataParts & parts,
    const StorageMetadataPtr & metadata,
    const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot,
    const ContextPtr & context)
{
    const bool has_metadata_mutations = mutations_snapshot && mutations_snapshot->hasMetadataMutations();
    const auto column_in_table = metadata->getColumns().tryGetPhysical(column_name);
    return std::ranges::any_of(parts, [&](const RangesInDataPart & part)
    {
        const auto & data_part = *part.data_part;
        AlterConversionsPtr alter_conversions;
        /// A projection part carries a fake data version, which makes every mutation look pending.
        if (has_metadata_mutations && !data_part.isProjectionPart())
            alter_conversions = MergeTreeData::getAlterConversionsForPart(part.data_part, mutations_snapshot, context
#if CLICKHOUSE_CLOUD
                , context->getAccess()->getEnabledMaskingPolicies()
#endif
            );

        const bool is_renamed = alter_conversions && alter_conversions->isColumnRenamed(column_name);
        const auto name_in_part = is_renamed ? alter_conversions->getColumnOldName(column_name) : column_name;

        const bool share_nested = (*data_part.storage.getSettings())[MergeTreeSetting::share_nested_offsets];
        /// A column of the table that has the name of a subcolumn of another column (`a.size0` next to an `Array`
        /// column `a`) is filled from its default in a part that does not hold it, see `tryGetColumnForTable`.
        /// The old name of a pending `RENAME COLUMN` was the name of a column, but the current metadata does not
        /// declare it any more, so it is looked up only among the columns of the part, not among their subcolumns.
        const auto column_in_part = is_renamed
            ? data_part.getColumnsDescription().tryGetPhysical(name_in_part)
            : data_part.tryGetColumnForTable(name_in_part, metadata->getColumns());
        if (!column_in_part || (alter_conversions && alter_conversions->isColumnDropped(name_in_part, share_nested)))
            return true;

        /// A type changed from `Nullable` by a pending mutation: the read fills the `NULL` values from the default.
        return column_in_table && isNullableOrLowCardinalityNullable(column_in_part->type)
            && !isNullableOrLowCardinalityNullable(column_in_table->type);
    });
}

bool ReadFromMergeTree::fillsColumnFromDefaultInSomePart(const String & column_name) const
{
    return isFilledFromDefaultInSomePart(column_name, getParts(), storage_snapshot->metadata, mutations_snapshot, context);
}

/// The columns the assignments and the predicate of an `UPDATE` or a `DELETE` read.
static Names getColumnsReadByMutationCommand(const MutationCommand & command)
{
    if (command.type != MutationCommand::UPDATE && command.type != MutationCommand::DELETE)
        return {};

    const auto alter = command.ast();
    RequiredSourceColumnsVisitor::Data required_columns;
    if (command.type == MutationCommand::UPDATE && alter->update_assignments)
    {
        auto assignments = alter->update_assignments->clone();
        RequiredSourceColumnsVisitor(required_columns).visit(assignments);
    }
    if (alter->predicate)
    {
        auto predicate = alter->predicate->clone();
        RequiredSourceColumnsVisitor(required_columns).visit(predicate);
    }

    const auto names = required_columns.requiredColumns();
    return Names(names.begin(), names.end());
}

bool ReadFromMergeTree::recomputesColumnsNonDeterministically() const
{
    if ((!mutations_snapshot || !mutations_snapshot->hasDataMutations()) && !data.hasEnabledMaskingPolicies(context))
        return false;

    const auto & metadata = storage_snapshot->metadata;
    const auto & columns = metadata->getColumns();
    const MaterializedColumnDependencies dependencies(columns, context);
    for (const auto & part : getParts())
    {
        /// A projection part carries a fake data version, which makes every mutation look pending.
        if (part.data_part->isProjectionPart())
            continue;

        const auto alter_conversions = MergeTreeData::getAlterConversionsForPart(part.data_part, mutations_snapshot, context
#if CLICKHOUSE_CLOUD
            , context->getAccess()->getEnabledMaskingPolicies()
#endif
        );
        const auto & changed_columns = alter_conversions->getAllUpdatedColumns();
        const auto & commands = alter_conversions->getMutationCommands();
        if (changed_columns.empty() && commands.empty())
            continue;

        /// What the read computes: the recomputed `MATERIALIZED` columns, and the assignments and the predicates of the
        /// commands, through the columns they read.
        Names computed_from;
        NameSet recomputed_set;
        for (const auto & column : columns.getMaterialized())
        {
            if (!changed_columns.empty() && !dependencies.findColumnsToRecalculate(column.name, changed_columns).empty())
            {
                computed_from.push_back(column.name);
                recomputed_set.insert(column.name);
            }
        }
        for (const auto & command : commands)
            std::ranges::move(getColumnsReadByMutationCommand(command), std::back_inserter(computed_from));
        if (computed_from.empty())
            continue;

        /// A computed column reads the columns it is computed from as the read has them: a recomputed one, or one the read
        /// fills from its default in this part, such as a column added after the part was written.
        const RangesInDataParts this_part{part};
        const auto non_deterministic = getNonDeterministicDefaults(computed_from, columns, [&](const String & column)
        {
            return recomputed_set.contains(column) || isFilledFromDefaultInSomePart(column, this_part, metadata, mutations_snapshot, context);
        }, context);
        if (!non_deterministic.empty())
            return true;
    }
    return false;
}

bool ReadFromMergeTree::computesColumnsNonDeterministically() const
{
    if (recomputesColumnsNonDeterministically())
        return true;

    const auto is_filled_from_default = [&](const String & column) { return fillsColumnFromDefaultInSomePart(column); };
    return !getNonDeterministicDefaults(
        all_column_names, storage_snapshot->metadata->getColumns(), is_filled_from_default, context).empty();
}

Names ReadFromMergeTree::getLazilyReadColumns(const NameSet & required_outputs) const
{
    NameSet columns_to_keep;

    for (const auto & column_name : required_outputs)
        columns_to_keep.insert(column_name);

    if (query_info.row_level_filter)
    {
        for (const auto * input : query_info.row_level_filter->actions.getInputs())
            columns_to_keep.insert(input->result_name);
    }


    if (query_info.prewhere_info)
    {
        for (const auto * input : query_info.prewhere_info->prewhere_actions.getInputs())
            columns_to_keep.insert(input->result_name);
    }

    const auto & virtuals = getStorageMetadata()->virtuals;

    Names columns_to_remove;
    for (const auto & column_name : all_column_names)
        if (!columns_to_keep.contains(column_name) && !virtuals.has(column_name))
            columns_to_remove.push_back(column_name);

    /// A lazy read would fill such a column with values of its own, other than the ones the columns of the main read
    /// computed from it have.
    const auto non_deterministic = getNonDeterministicDefaults(
        columns_to_remove, storage_snapshot->metadata->getColumns(), [&](const String & column)
        {
            return isFilledFromDefaultInSomePart(column, getParts(), storage_snapshot->metadata, mutations_snapshot, context);
        }, context);
    std::erase_if(columns_to_remove, [&](const String & column_name) { return non_deterministic.contains(column_name); });
    return columns_to_remove;
}

std::unique_ptr<LazilyReadFromMergeTree> ReadFromMergeTree::keepOnlyRequiredColumnsAndCreateLazyReadStep(const NameSet & required_outputs)
{
    if (output_header == nullptr)
        return {};

    const Names columns_to_remove = getLazilyReadColumns(required_outputs);
    if (columns_to_remove.empty())
        return {};

    const NameSet removed(columns_to_remove.begin(), columns_to_remove.end());
    Names new_column_names;
    for (const auto & column_name : all_column_names)
        if (!removed.contains(column_name))
            new_column_names.push_back(column_name);

    auto lazy_reading_header = std::make_shared<const Block>(
        MergeTreeSelectProcessor::transformHeader(
            storage_snapshot->getSampleBlockForColumns(columns_to_remove),
            nullptr, //query_info.row_level_filter,
            nullptr) //query_info.prewhere_info)
    );

    PartRangesReadInfo info(getParts(), context->getSettingsRef(), *data.getSettings());

    /// The lazy step re-reads by offset only rows this step already filtered, so it needs no bitmap.
    StorageSnapshotPtr lazy_storage_snapshot = storage_snapshot;
    if (tryGetDeleteBitmapSnapshot(*storage_snapshot))
    {
        const auto & snapshot_data = assert_cast<const MergeTreeData::SnapshotData &>(*storage_snapshot->data);
        auto lazy_snapshot_data = std::make_unique<MergeTreeData::SnapshotData>();
        lazy_snapshot_data->storage = snapshot_data.storage;
        lazy_snapshot_data->parts = snapshot_data.parts;
        lazy_snapshot_data->mutations_snapshot = snapshot_data.mutations_snapshot;
        lazy_storage_snapshot = storage_snapshot->clone(std::move(lazy_snapshot_data));
    }

    auto new_reading = std::make_unique<LazilyReadFromMergeTree>(
        std::move(lazy_reading_header),
        block_size.max_block_size_rows,
        info.min_marks_for_concurrent_read,
        reader_settings,
        mutations_snapshot,
        std::move(lazy_storage_snapshot),
        context,
        data.getLogName());

    all_column_names = std::move(new_column_names);

    output_header = std::make_shared<const Block>(MergeTreeSelectProcessor::transformHeader(
        storage_snapshot->getSampleBlockForColumns(all_column_names),
        query_info.row_level_filter,
        query_info.prewhere_info));

    /// Update analysis result if it exists
    if (analyzed_result_ptr)
        analyzed_result_ptr->column_names_to_read = all_column_names;

    required_source_columns = all_column_names;

    lazy_read_rows = std::make_shared<LazyMaterializingRows>();
    new_reading->setLazyMaterializingRows(lazy_read_rows);
    columns_read_lazily = columns_to_remove;

    return new_reading;
}

ReadFromMergeTree::PartOffsetColumns ReadFromMergeTree::addStartingPartOffsetAndPartOffset()
{
    PartOffsetColumns result;

    /// A read column consumed by a filter is exposed again by adding it back to the filter outputs,
    /// the same way `PREWHERE` keeps pass-through columns. When the column is the filter column itself
    /// (e.g. `PREWHERE _part_offset`), it is already among the outputs, so the remove-filter flag is
    /// cleared instead: after filtering it keeps its original values for the surviving rows.
    /// Both are required for the data-read pipeline to actually emit it, not only for the plan header.
    auto reexpose_in_filter = [](ActionsDAG & filter_actions, const String & filter_column_name, bool & remove_filter_column, const String & column_name) -> bool
    {
        auto & dag_outputs = filter_actions.getOutputs();
        for (const auto * input : filter_actions.getInputs())
        {
            if (input->result_name != column_name)
                continue;

            if (std::ranges::find(dag_outputs, input) == dag_outputs.end())
            {
                dag_outputs.push_back(input);
                return true;
            }

            if (filter_column_name == column_name && remove_filter_column)
            {
                remove_filter_column = false;
                return true;
            }
        }
        return false;
    };

    auto expose_in_output = [&](const String & column_name) -> bool
    {
        if (output_header && output_header->has(column_name))
            return false;

        bool reexposed = false;
        if (query_info.row_level_filter)
            reexposed |= reexpose_in_filter(
                query_info.row_level_filter->actions,
                query_info.row_level_filter->column_name,
                query_info.row_level_filter->do_remove_column,
                column_name);
        if (query_info.prewhere_info)
            reexposed |= reexpose_in_filter(
                query_info.prewhere_info->prewhere_actions,
                query_info.prewhere_info->prewhere_column_name,
                query_info.prewhere_info->remove_prewhere_column,
                column_name);

        if (!reexposed && std::ranges::find(all_column_names, column_name) == all_column_names.end())
            all_column_names.insert(all_column_names.begin(), column_name);

        return true;
    };

    result.added_part_starting_offset = expose_in_output("_part_starting_offset");
    result.added_part_offset = expose_in_output("_part_offset");

    if (result.added_part_starting_offset || result.added_part_offset)
    {
        output_header = std::make_shared<const Block>(MergeTreeSelectProcessor::transformHeader(
            storage_snapshot->getSampleBlockForColumns(all_column_names),
            query_info.row_level_filter,
            query_info.prewhere_info));

        /// Update analysis result if it exists
        if (analyzed_result_ptr)
            analyzed_result_ptr->column_names_to_read = all_column_names;

        required_source_columns = all_column_names;
    }

    /// Virtual columns, so their names are unique.
    result.part_starting_offset_position = output_header->getPositionByName("_part_starting_offset");
    result.part_offset_position = output_header->getPositionByName("_part_offset");
    return result;
}

bool ReadFromMergeTree::supportsSkipIndexesOnDataRead() const
{
    if (!indexes || !indexes->use_skip_indexes || indexes->skip_indexes.empty())
        return false;

    /// When a vector similarity index is present, disable the use_skip_indexes_on_data_read path entirely and apply
    /// all skip indexes during index analysis instead - the vector index runs first (it is the most selective) and the
    /// remaining skip indexes run after it.
    const bool has_vector_similarity_index = std::ranges::any_of(indexes->skip_indexes.useful_indices, [](const auto & idx)
    {
        return idx.index->isVectorSimilarityIndex();
    });
    if (has_vector_similarity_index)
        return false;

    const auto & settings = context->getSettingsRef();
    if (!settings[Setting::use_skip_indexes_on_data_read])
        return false;

    /// Remove this after statistics based cardinality estimation is enabled.
    if (query_info.query_tree)
    {
        const QueryTreeNodePtr & join_tree_node = query_info.query_tree->as<QueryNode &>().getJoinTreeNode();

        if (join_tree_node && (join_tree_node->getNodeType() == QueryTreeNodeType::JOIN || join_tree_node->getNodeType() == QueryTreeNodeType::CROSS_JOIN))
            return false;
    }

    if (query_info.isFinal() && settings[Setting::use_skip_indexes_if_final_exact_mode])
        return false;

    /// Settings `read_overflow_mode = 'throw'` with `max_rows_to_read` (and the symmetric
    /// `read_overflow_mode_leaf` with `max_rows_to_read_leaf`) are evaluated early during execution,
    /// during initialization of the pipeline based on estimated row counts. Estimation doesn't work properly
    /// if the skip index is evaluated during data read (scan).
    /// The leaf limit disables it at every `distributed_depth`, unlike `hasThrowingReadRowLimit`:
    /// automatic parallel replicas give the analysis of a local read to a leaf read.
    if (settings[Setting::read_overflow_mode] == OverflowMode::THROW && settings[Setting::max_rows_to_read])
        return false;
    if (settings[Setting::read_overflow_mode_leaf] == OverflowMode::THROW && settings[Setting::max_rows_to_read_leaf])
        return false;

    /// Same for `max_partitions_to_read`: it is checked before the read, so parts that a skip index
    /// would drop must already be excluded by index analysis.
    if (getMaxPartitionsToRead(settings, *data_settings) > 0)
        return false;

    /// Pending ALTER mutations (e.g. `MODIFY COLUMN`) can change the type of an indexed column,
    /// making the existing on-disk index data incompatible with the current column type, and a pending
    /// `DROP COLUMN` makes the reader return defaults instead of the indexed values.
    /// In the data-read phase the skip index is applied without the per-part `can_use_index` check
    /// that `filterPartsByPrimaryKeyAndSkipIndexes` performs, so disable the feature entirely when
    /// any data/alter/metadata mutations or patches are pending.
    if (mutations_snapshot->hasDataMutations() || mutations_snapshot->hasAlterMutations()
        || mutations_snapshot->hasMetadataMutations() || mutations_snapshot->hasPatchParts())
        return false;

    /// A masking policy rewrites columns at read time but is not part of the mutation snapshot, so the
    /// on-disk skip indexes (including the minmax bounds used for top-K pruning) describe unmasked values.
    /// The data-read path has no per-part `can_use_index` check, so disable it entirely in this case.
    if (data.hasEnabledMaskingPolicies(context))
        return false;

    return true;
}


void ReadFromMergeTree::logPredicateStatistics(const AnalysisResult & result) const
{
    UInt64 sample_rate = context->getSettingsRef()[Setting::predicate_statistics_sample_rate];
    if (sample_rate == 0)
        return;

    if (sample_rate > 1)
    {
        auto qid = CurrentThread::getQueryId();
        if (CityHash_v1_0_2::CityHash64(qid.data(), qid.size()) % sample_rate != 0)
            return;
    }

    auto predicate_stats_log = context->getPredicateStatisticsLog();
    if (!predicate_stats_log)
        return;

    if (result.index_stats.empty())
        return;

    auto storage_id = data.getStorageID();
    if (storage_id.database_name.empty())
        return;

    bool has_index_stats = false;
    for (const auto & stat : result.index_stats)
    {
        if (stat.type != IndexType::None && stat.part_name.empty())
        {
            has_index_stats = true;
            break;
        }
    }
    if (!has_index_stats)
        return;

    auto now = time(nullptr);
    predicate_stats_log->add([&](PredicateStatisticsLogElement & element)
    {
        element.event_date = static_cast<UInt16>(DateLUT::instance().toDayNum(now));
        element.event_time = now;
        element.database = storage_id.database_name;
        element.table = storage_id.table_name;
        element.query_id = String(CurrentThread::getQueryId());

        UInt64 prev_granules = 0;
        for (const auto & stat : result.index_stats)
        {
            if (stat.type == IndexType::None)
            {
                prev_granules = stat.num_granules_after;
                continue;
            }

            if (!stat.part_name.empty())
                continue;

            UInt64 total = prev_granules > 0 ? prev_granules : stat.num_granules_after;
            UInt64 after = stat.num_granules_after;

            element.index_names.push_back(stat.name.empty() ? toString(stat.type) : stat.name);
            element.index_types.push_back(toString(stat.type));
            element.total_granules.push_back(total);
            element.granules_after.push_back(after);
            element.index_selectivities.push_back(total > 0 ? static_cast<Float64>(after) / static_cast<Float64>(total) : 1.0);

            prev_granules = after;
        }
    });
}

/// Splits the analyzed marks across `bucket_count` distributed-read buckets as contiguous, mark-balanced
/// slices: bucket b gets global mark offsets [b*M/bucket_count, (b+1)*M/bucket_count) of the parts' marks
/// flattened in analyzed order (M = total marks). Computed on the coordinator so a worker never re-derives
/// ranges. Consecutive ranges of one part are coalesced; a bucket with no marks is left empty.
static VectorWithMemoryTracking<RangesInDataPartsDescription> sliceMarksAcrossBuckets(const RangesInDataParts & parts, size_t bucket_count)
{
    VectorWithMemoryTracking<RangesInDataPartsDescription> result(bucket_count);
    const size_t total_marks = parts.getMarksCountAllParts();
    if (total_marks == 0 || bucket_count == 0)
        return result;

    auto bucket_end_global = [&](size_t bucket) -> size_t
    {
        return bucket + 1 >= bucket_count ? total_marks : ((bucket + 1) * total_marks) / bucket_count;
    };

    size_t current_bucket = 0;
    size_t global_offset = 0;
    for (const auto & part : parts)
    {
        const auto & info = part.data_part->info;
        for (const auto & range : part.ranges)
        {
            const size_t length = range.end - range.begin;
            size_t covered = 0;
            while (covered < length)
            {
                const size_t global_mark = global_offset + covered;
                while (current_bucket + 1 < bucket_count && global_mark >= bucket_end_global(current_bucket))
                    ++current_bucket;
                const size_t take = std::min(length - covered, bucket_end_global(current_bucket) - global_mark);
                const MarkRange sub_range{range.begin + covered, range.begin + covered + take};
                auto & bucket = result[current_bucket];
                if (!bucket.empty() && bucket.back().info == info)
                    bucket.back().ranges.push_back(sub_range);
                else
                {
                    RangesInDataPartDescription desc;
                    desc.info = info;
                    desc.ranges = MarkRanges{sub_range};
                    bucket.push_back(std::move(desc));
                }
                covered += take;
            }
            global_offset += length;
        }
    }
    return result;
}

Pipe ReadFromMergeTree::createEmptyPipe(size_t num_streams) const
{
    Pipes pipes;
    pipes.reserve(num_streams);
    for (size_t i = 0; i < num_streams; ++i)
        pipes.emplace_back(std::make_shared<NullSource>(getOutputHeader()));

    return Pipe::unitePipes(std::move(pipes));
}

size_t ReadFromMergeTree::getNumStreamsWhenNothingToRead(const AnalysisResult & result) const
{
    /// The layers are a static pre-split of the parts made by `optimizeJoinByShards`, and the number of
    /// output ports is a part of that plan: the JOIN above consumes exactly one port per layer and pairs
    /// the ports of its two sides positionally. The layers are built from the parts of all the sources at
    /// once, so both sides always get the same number of them, even when a source contributes no parts to
    /// a layer. That is why an empty layer still occupies its port instead of being dropped, and why a
    /// source that reads nothing at all must produce one port per layer as well: collapsing it to a single
    /// port makes the two sides disagree on the number of shards. The same reasoning does not apply to a
    /// read coordinated across parallel replicas, which ignores the layers (see `spreadMarkRanges`).
    if (result.split_parts.layers.empty() || is_parallel_reading_from_replicas)
        return 1;

    return result.split_parts.numStreams();
}

void ReadFromMergeTree::readDistributedReadTaskBuckets(const BuildQueryPipelineSettings & settings)
{
    /// Read this task's lanes from this read's own bucket parameter, in the layout
    /// `serializeDistributedReadBuckets` wrote.
    String blob = settings.parameter_lookup->getParameter(distributed_read_param_name).safeGet<String>();
    ReadBufferFromString buf(blob);
    const auto & primary_key = storage_snapshot->metadata->getPrimaryKey();
    DB::FormatSettings format_settings;
    size_t num_lanes = 0;
    readVarUInt(num_lanes, buf);
    /// The coordinator sends one lane per bucket of the task, an empty bucket included, and a read
    /// without FINAL has one bucket per task.
    if (num_lanes == 0 || (!isQueryWithFinal() && num_lanes != 1))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Distributed read: the task has {} lanes, expected {}", num_lanes, isQueryWithFinal() ? "at least 1" : "1");
    distributed_read_task_buckets.clear();
    distributed_read_task_buckets.reserve(num_lanes);
    for (size_t lane = 0; lane < num_lanes; ++lane)
    {
        DistributedReadBucket bucket;
        bucket.marks.deserialize(buf, settings.distributed_execution_formats.readBucketMarksVersion());
        readBinary(bucket.needs_merge, buf);
        if (bucket.needs_merge)
        {
            size_t border_arity = 0;
            readVarUInt(border_arity, buf);
            if (border_arity > primary_key.data_types.size())
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Distributed read: the layer borders have {} columns, the primary key has {}",
                    border_arity, primary_key.data_types.size());
            size_t num_borders = 0;
            readVarUInt(num_borders, buf);
            bucket.borders.assign(num_borders, VectorWithMemoryTracking<Field>(border_arity));
            for (auto & border : bucket.borders)
                for (size_t i = 0; i < border_arity; ++i)
                    primary_key.data_types[i]->getDefaultSerialization()->deserializeBinary(border[i], buf, format_settings);
            readVarUInt(bucket.index, buf);
        }
        distributed_read_task_buckets.push_back(std::move(bucket));
    }

    /// The bucket of a read without FINAL names each part once, because its parts are matched to the local parts by name.
    if (!isQueryWithFinal())
    {
        NameSet bucket_parts;
        for (const auto & part_desc : distributed_read_task_buckets.front().marks)
            if (!bucket_parts.insert(part_desc.info.getPartNameV1()).second)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Distributed read: part {} is named more than once in the bucket", part_desc.info.getPartNameV1());
    }

    /// Every range is installed as it is, so it must lie within its part. A part this replica does not have
    /// is reported where the marks are matched to the local parts.
    UnorderedMapWithMemoryTracking<String, size_t> marks_count_by_part;
    if (prepared_parts)
        for (const auto & part : *prepared_parts)
            marks_count_by_part.emplace(part.data_part->info.getPartNameV1(), part.data_part->index_granularity->getMarksCountWithoutFinal());
    for (const auto & bucket : distributed_read_task_buckets)
        for (const auto & part_desc : bucket.marks)
        {
            auto it = marks_count_by_part.find(part_desc.info.getPartNameV1());
            if (it == marks_count_by_part.end())
                continue;
            for (const auto & range : part_desc.ranges)
                if (range.begin >= range.end || range.end > it->second)
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "Distributed read: mark range [{}, {}) of part {} is not within its {} marks",
                        range.begin, range.end, it->first, it->second);
        }
}

bool ReadFromMergeTree::pinPartsToReceivedMarks()
{
    /// `getSampling` turns an absolute sample size into a ratio of the rows of the parts it is given, so
    /// it must see the whole snapshot, as on the coordinator. The ranges are pinned after the analysis.
    if (isQueryWithSampling())
        return false;

    /// `AnalysisResult::checkLimits` admits a read to `max_concurrent_queries` by the number of marks it
    /// selects, which must be those of the whole read, not of this task's bucket. Until the replicas get
    /// the admission decision of the whole read, such a table keeps the analysis of the whole snapshot.
    if ((*data_settings)[MergeTreeSetting::max_concurrent_queries] > 0
        && (*data_settings)[MergeTreeSetting::min_marks_to_honor_max_concurrent_queries] > 0)
        return false;

    /// `AnalysisResult::checkLimits` counts the partitions of the analysis result against
    /// `max_partitions_to_read`. A FINAL replica kept the whole selection there, so the limit held for the
    /// whole read; pinned, it would count only the partitions of this task's lanes.
    if (isQueryWithFinal() && getMaxPartitionsToRead(context->getSettingsRef(), *data_settings) > 0)
        return false;

    /// The coordinator has already analyzed the whole table and this task reads only its share, so the
    /// analysis here starts from the received marks instead of from every part of the snapshot.
    /// A non-FINAL read has one bucket, which names each part once. The lanes of a FINAL read can name
    /// one part several times, and the primary-key-range layers can share a boundary granule, so the
    /// ranges of a part are merged. `MarkRange::operator<` rejects intersecting ranges, so they are
    /// sorted by their beginning.
    UnorderedMapWithMemoryTracking<String, MarkRanges> received_ranges;
    for (const auto & bucket : distributed_read_task_buckets)
        for (const auto & part_desc : bucket.marks)
        {
            auto & ranges = received_ranges[part_desc.info.getPartNameV1()];
            ranges.insert(ranges.end(), part_desc.ranges.begin(), part_desc.ranges.end());
        }

    for (auto & [part_name, ranges] : received_ranges)
    {
        std::sort(ranges.begin(), ranges.end(), [](const MarkRange & lhs, const MarkRange & rhs) { return lhs.begin < rhs.begin; });
        MarkRanges merged;
        for (const auto & range : ranges)
        {
            if (!merged.empty() && range.begin <= merged.back().end)
                merged.back().end = std::max(merged.back().end, range.end);
            else
                merged.push_back(range);
        }
        ranges = std::move(merged);
    }

    /// Keeps the snapshot order, which the analysis relies on (it matches its result to its input by
    /// `part_index_in_query`), and each part's offsets in the query, which `_part_starting_offset` reads.
    auto task_parts = std::make_shared<RangesInDataParts>();
    task_parts->reserve(received_ranges.size());
    for (const auto & part : *prepared_parts)
    {
        auto it = received_ranges.find(part.data_part->info.getPartNameV1());
        if (it == received_ranges.end())
            continue;

        RangesInDataPart task_part = part;
        task_part.ranges = std::move(it->second);
        task_parts->push_back(std::move(task_part));
        received_ranges.erase(it);
    }

    if (!received_ranges.empty())
        throw Exception(ErrorCodes::NO_SUCH_DATA_PART,
            "Distributed read: part {} selected by the coordinator is not available on this replica "
            "(diverged by merge or replication lag); retry the query", received_ranges.begin()->first);

    prepared_parts = std::move(task_parts);
    return true;
}

bool ReadFromMergeTree::workerIndexAnalysisCanPruneReceivedMarks() const
{
    /// The worker analyzes the same parts with the same filter as the coordinator, except for the `IN`
    /// subquery sets. The coordinator builds them for its index analysis only if
    /// `use_index_for_in_with_subqueries` allows it, while the worker receives them as values, i.e. as
    /// sets from tuples, which the index analysis uses regardless of the setting. A worker cannot tell
    /// such a set from a literal `IN` list, which the coordinator used too, so it counts both.
    if (context->getSettingsRef()[Setting::use_index_for_in_with_subqueries])
        return false;

    auto has_set_from_tuple = [](const ActionsDAG & dag)
    {
        for (const auto & node : dag.getNodes())
        {
            if (node.type != ActionsDAG::ActionType::COLUMN || !node.column)
                continue;
            const IColumn * column = node.column.get();
            if (const auto * column_const = typeid_cast<const ColumnConst *>(column))
                column = &column_const->getDataColumn();
            const auto * column_set = typeid_cast<const ColumnSet *>(column);
            if (column_set && typeid_cast<const FutureSetFromTuple *>(column_set->getData().get()))
                return true;
        }
        return false;
    };

    return (query_info.filter_actions_dag && has_set_from_tuple(*query_info.filter_actions_dag))
        || (query_info.prewhere_info && has_set_from_tuple(query_info.prewhere_info->prewhere_actions))
        || (query_info.row_level_filter && has_set_from_tuple(query_info.row_level_filter->actions));
}

bool ReadFromMergeTree::canRecordInQueryConditionCache(const RangesInDataParts & parts, bool use_sampling) const
{
    /// If we have neither a WHERE nor a PREWHERE condition, the query condition cache doesn't save anything --> disable it.
    bool has_where_or_prewhere = query_info.prewhere_info || query_info.filter_actions_dag;
    if (!allow_query_condition_cache || !has_where_or_prewhere)
        return false;

    /// TODO(unique-key): unique-key multi-versioned bitmap is conflicted with the single-versioned query-condition cache
    if (storage_snapshot->metadata->hasUniqueKey())
        return false;

    /// SAMPLE-ing narrows the marks too, but the query condition cache cache key encodes only the WHERE predicate.
    /// Avoid that SAMPLE-narrowed entries poison the cache (later non-SAMPLE-ing queries would return wrong results).
    if (use_sampling)
        return false;

    if (filterDependsOnNonDeterministicVirtuals(storage_snapshot->metadata->virtuals, query_info))
        return false;

    /// See the same gate in `selectRangesToRead`.
    if (MergeTreeDataSelectExecutor::hasPendingAlterOrMetadataMutations(parts, mutations_snapshot))
        return false;

    /// The granules a TopK read drops depend on the running threshold, i.e. on the rows of every part
    /// in the read, not only on the part being read. The per-part `appliesMutationsBeforePrewhere` guard
    /// of the write paths is therefore not enough: a part without mutations of its own may record its
    /// granules as empty under a threshold tightened by rows that an on-fly mutation or a patch part
    /// rewrote in another part. The part names stay the same until the mutation is materialized, so a
    /// later read that does not apply it (`apply_mutations_on_fly = 0`, `apply_patch_parts = 0`, or any
    /// read after `KILL MUTATION`) would skip rows. A read with such a snapshot never consults the cache
    /// (see `filterPartsByQueryConditionCache`), so don't write from it either. See issue #122564.
    if (top_k_filter_info && mutations_snapshot
        && (mutations_snapshot->hasDataMutations() || mutations_snapshot->hasPatchParts()))
        return false;

    return true;
}

void ReadFromMergeTree::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    /// A distributed worker reads its per-read bucket task parameter: the coordinator's marks, whether it
    /// needs a FINAL merge, and (for a merge layer) the borders + index. It is read before the index
    /// analysis, which then does not repeat the coordinator's, except for a read with sampling (see
    /// `pinPartsToReceivedMarks`). An optimization of the worker's plan may have run the analysis already,
    /// over the whole snapshot; then it stays as it is.
    bool pinned_parts_to_received_marks = false;
    if (distributed_read_bucket_count > 0 && settings.parameter_lookup)
    {
        readDistributedReadTaskBuckets(settings);
        if (!analyzed_result_ptr)
        {
            pinned_parts_to_received_marks = pinPartsToReceivedMarks();
            if (pinned_parts_to_received_marks)
                index_analysis_done_by_coordinator = !workerIndexAnalysisCanPruneReceivedMarks();
        }
    }

    auto & result = getAnalysisResult();

    /// The parts this read finally reads are the ones the lazy read of the columns it leaves out reads its rows from.
    if (lazy_read_rows)
        lazy_read_rows->addPartsOfMainRead(result.parts_with_ranges, storage_snapshot);

    /// Before any pool or processor copies the settings: both build the PREWHERE steps and must agree on them.
    reader_settings.read_ahead_prewhere_columns = canReadPrewhereColumnsAhead(result.parts_with_ranges);

    /// `spreadMarkRanges` consumes `result.split_parts`, so remember the number of ports the plan expects
    /// before it is moved from.
    const size_t num_streams_when_nothing_to_read = getNumStreamsWhenNothingToRead(result);

    logPredicateStatistics(result);

    /// A distributed worker matches the coordinator's marks (read above, in `readDistributedReadTaskBuckets`)
    /// to local parts by name, and a part this replica no longer has is a retryable error (it diverged by
    /// merge or lag).
    if (distributed_read_bucket_count > 0 && settings.parameter_lookup)
    {
        /// The coordinator selects parts without this worker's index analysis, so its marks can name a part
        /// this read pruned. Such a part holds no row the query can match (the worker filters rows with the
        /// same shipped IN set it prunes with), so drop it; a name the snapshot lacks too is really gone.
        {
            NameSet shortlisted_parts;
            for (const auto & part : result.parts_with_ranges)
                shortlisted_parts.insert(part.data_part->info.getPartNameV1());
            NameSet snapshot_parts;
            if (prepared_parts)
                for (const auto & part : *prepared_parts)
                    snapshot_parts.insert(part.data_part->info.getPartNameV1());

            NameSet received_parts;
            NameSet scanned_parts;
            for (auto & bucket : distributed_read_task_buckets)
            {
                RangesInDataPartsDescription marks_to_read;
                for (auto & part_desc : bucket.marks)
                {
                    const String part_name = part_desc.info.getPartNameV1();
                    received_parts.insert(part_name);
                    if (shortlisted_parts.contains(part_name))
                    {
                        scanned_parts.insert(part_name);
                        marks_to_read.push_back(std::move(part_desc));
                    }
                    else if (!snapshot_parts.contains(part_name))
                        throw Exception(ErrorCodes::NO_SUCH_DATA_PART,
                            "Distributed read: part {} selected by the coordinator is not available on this replica "
                            "(diverged by merge or replication lag); retry the query", part_name);
                }
                bucket.marks = std::move(marks_to_read);
            }

            /// The coordinator can split one part's marks over several lanes, so count part names, not entries.
            ProfileEvents::increment(ProfileEvents::DistributedPlanWorkerPartsReceived, received_parts.size());
            ProfileEvents::increment(ProfileEvents::DistributedPlanWorkerPartsScanned, scanned_parts.size());
            ProfileEvents::increment(ProfileEvents::DistributedPlanWorkerPartsPruned, received_parts.size() - scanned_parts.size());
        }

        /// A FINAL worker resolves each lane's marks against its parts in
        /// `spreadMarkRangesAmongStreamsFinal`. A non-FINAL read has one bucket: pin its marks here so the
        /// plain read path reads exactly them.
        if (!isQueryWithFinal())
        {
            const auto & bucket_marks = distributed_read_task_buckets.front().marks;
            UnorderedMapWithMemoryTracking<String, RangesInDataPart> parts_by_name;
            for (auto & part : result.parts_with_ranges)
                parts_by_name.emplace(part.data_part->info.getPartNameV1(), std::move(part));
            RangesInDataParts bucket_parts;
            bucket_parts.reserve(bucket_marks.size());
            for (const auto & part_desc : bucket_marks)
            {
                auto it = parts_by_name.find(part_desc.info.getPartNameV1());
                if (it == parts_by_name.end())
                    throw Exception(ErrorCodes::NO_SUCH_DATA_PART,
                        "Distributed read: part {} selected by the coordinator is not available on this replica "
                        "(diverged by merge or replication lag); retry the query", part_desc.info.getPartNameV1());
                /// The analysis of pinned parts ran over these marks, so its ranges are the marks of this bucket
                /// it did not prune. An analysis that ran before pinning covered the whole snapshot.
                RangesInDataPart part = std::move(it->second);
                if (!pinned_parts_to_received_marks)
                    part.ranges = part_desc.ranges;
                bucket_parts.push_back(std::move(part));
            }
            result.parts_with_ranges = std::move(bucket_parts);
        }

        /// Cannot cache PREWHERE results when ranges are pinned per bucket.
        reader_settings.use_query_condition_cache = false;
    }

    /// Do not keep data parts in snapshot.
    {
        auto stripped_snapshot_data = std::make_unique<MergeTreeData::SnapshotData>();
        if (const auto * snapshot_data = dynamic_cast<const MergeTreeData::SnapshotData *>(storage_snapshot->data.get()))
        {
            stripped_snapshot_data->storage = snapshot_data->storage;
            stripped_snapshot_data->mutations_snapshot = snapshot_data->mutations_snapshot;
            /// Kept: the read pool resolves delete bitmaps through it.
            stripped_snapshot_data->uk_read_snapshot = snapshot_data->uk_read_snapshot;
        }

        /// The snapshot object may be shared with other query plan steps.
        /// So replace our own pointer with a stripped clone instead of mutating the shared object in place.
        storage_snapshot = storage_snapshot->clone(std::move(stripped_snapshot_data));
    }

    /// Check if we should apply row policy and prewhere after FINAL instead of during reading
    /// (for correct behavior with ReplacingMergeTree where row policy should not affect which row "wins" during deduplication)
    /// also PREWHERE must always be executed after row policy, so if row policy is deferred, prewhere must be too
    if (deferred_row_level_filter || deferred_prewhere_info)
    {
        if (deferred_row_level_filter)
            query_info.row_level_filter = nullptr;
        if (deferred_prewhere_info)
            query_info.prewhere_info = nullptr;


        /// Ensure columns required by deferred filters are included in the columns to read
        /// Without this, SELECT x would fail if row policy uses column y
        NameSet columns_to_read_set(result.column_names_to_read.begin(), result.column_names_to_read.end());
        NameSet all_columns_set(all_column_names.begin(), all_column_names.end());

        auto add_required_columns = [&](const Names & required_columns)
        {
            for (const auto & col : required_columns)
            {
                if (!columns_to_read_set.contains(col))
                {
                    result.column_names_to_read.push_back(col);
                    columns_to_read_set.insert(col);
                }
                if (!all_columns_set.contains(col))
                {
                    all_column_names.push_back(col);
                    all_columns_set.insert(col);
                }
            }
        };

        if (deferred_row_level_filter)
            add_required_columns(deferred_row_level_filter->actions.getRequiredColumnsNames());

        if (deferred_prewhere_info)
            add_required_columns(deferred_prewhere_info->prewhere_actions.getRequiredColumnsNames());

        /// The declared output header must not change here: parent steps, and under
        /// `make_distributed_plan` an already serialized `ShuffleReceiveStep`, are built from it.
        /// The deferred filters run as pipeline transforms and the converting actions below restore it.

        LOG_DEBUG(
            log,
            "Deferring filters to after FINAL: row_policy={}, prewhere={}. columns_to_read={}",
            deferred_row_level_filter != nullptr,
            deferred_prewhere_info != nullptr,
            fmt::join(result.column_names_to_read, ","));
    }

    shared_virtual_fields.emplace("_sample_factor", result.sampling.used_sample_factor);
    shared_virtual_fields.emplace("_table", data.getStorageID().getTableName());
    shared_virtual_fields.emplace("_database", data.getStorageID().getDatabaseName());

    LOG_DEBUG(
        log,
        "Selected {}/{} parts by partition key, {} parts by primary key, {}/{} marks by primary key, {} marks to read from {} ranges",
        result.parts_before_pk,
        result.total_parts,
        result.selected_parts,
        result.selected_marks_pk,
        result.total_marks_pk,
        result.selected_marks,
        result.selected_ranges);

    // Adding partition info to QueryAccessInfo.
    if (context->hasQueryContext() && !query_info.is_internal)
    {
        Names partition_names;
        for (const auto & part : result.parts_with_ranges)
        {
            partition_names.emplace_back(
                fmt::format("{}.{}", data.getStorageID().getFullNameNotQuoted(), part.data_part->info.getPartitionId()));
        }
        context->getQueryContext()->addQueryAccessInfo(partition_names);
    }

    ProfileEvents::increment(ProfileEvents::SelectedParts, result.selected_parts);
    ProfileEvents::increment(ProfileEvents::SelectedPartsTotal, result.total_parts);
    ProfileEvents::increment(ProfileEvents::SelectedMarksTotal, result.total_marks_pk);
    /// SelectedRanges / SelectedMarks are accounted below, after we know whether a read-time
    /// skip-index reader will be installed: such a reader re-counts them post-pruning, so
    /// incrementing here as well would double-count.

    auto query_id_holder = result.checkLimits(*context, data, *data_settings);

    if (!canRecordInQueryConditionCache(result.parts_with_ranges, result.sampling.use_sampling))
        reader_settings.use_query_condition_cache = false;

    /// For a TopK read, granules fully filtered by the dynamic `__topKFilter` PREWHERE may be
    /// recorded in the query condition cache under a key salted with the TopK plan parameters,
    /// part set, and a deterministic post-PREWHERE filter that determines the running threshold (see
    /// `MergeTreeSelectProcessor::read` for the write and
    /// `MergeTreeDataSelectExecutor::filterPartsByQueryConditionCache` for the consult).
    /// `allow_query_condition_cache` is already false here when `use_query_condition_cache_for_top_k`
    /// is off (see `setTopKColumn`), so reaching this point with the cache on means the salt applies.
    if (top_k_filter_info && allow_top_k_prewhere_query_condition_cache && reader_settings.use_query_condition_cache
        && (!query_info.filter_actions_dag
            || isDeterministicAllowingTopKFilter(query_info.filter_actions_dag->getOutputs().front())))
    {
        size_t salt = top_k_filter_info->condition_hash;
        if (query_info.filter_actions_dag)
            boost::hash_combine(salt, query_info.filter_actions_dag->getOutputs().front()->getHash());
        reader_settings.query_condition_cache_top_k_salt = salt;
    }

    if (top_k_filter_info)
        reader_settings.top_k_filter_rows_equal_to_threshold_dropped = top_k_filter_info->rows_equal_to_threshold_dropped;

    if (reader_settings.use_query_condition_cache && !top_k_filter_info)
        reader_settings.query_condition_cache_key_for_runtime_filtered_prewhere
            = getQueryConditionCacheKeyForRuntimeFilteredPrewhere(*this, reader_settings.query_condition_cache_settings_salt);

    /// At this point `query_info.prewhere_info` is final: query plan optimizations that update it have
    /// already run, and the deferred-after-FINAL case above has been applied.
    reader_settings.string_value_filters = MergeTreeSelectProcessor::getStringValueFilters(
        query_info.prewhere_info,
        query_info.row_level_filter,
        mutations_snapshot && mutations_snapshot->hasPatchParts(),
        context->getSettingsRef());

    /// Initializing parallel replicas coordinator with empty ranges to read in case of
    /// local plan for initiator to prevent coordinator initialization by other replicas
    /// (which may skip index analysis).
    if (result.parts_with_ranges.empty())
        announceEmptyReadRangesToCoordinatorIfInitiator();
    /// A replica that plans this table without the projection reads it as one Default stream: register that stream empty.
    else if (query_info.input_order_info && result.readFromProjection())
        announceEmptyReadRangesToCoordinatorIfInitiator(CoordinationMode::Default);

    if (result.parts_with_ranges.empty())
    {
        pipeline.init(createEmptyPipe(num_streams_when_nothing_to_read));
        return;
    }

    selected_marks = result.selected_marks;
    selected_rows = result.selected_rows;
    selected_parts = result.selected_parts;
    /// Projection, that needed to drop columns, which have appeared by execution
    /// of some extra expressions, and to allow execute the same expressions later.
    /// NOTE: It may lead to double computation of expressions.
    std::optional<ActionsDAG> result_projection;

    /// Optionally initializes index build context to filter on data reading. This context is shared across multiple
    /// MergeTreeSelectProcessor instances, and is used to construct and apply index filters in a thread-safe manner.
    MergeTreeIndexBuildContextPtr index_build_context;
    MergeTreeSkipIndexReaderPtr skip_index_reader;
    MergeTreeProjectionIndexReaderPtr projection_index_reader;

    /// Decide whether this read is gated on the build-side seal of a join (see
    /// enableSealGatedReading). The plan-level mark may be invalidated by decisions taken
    /// after it (parallel replicas enabled, reading split into layers for a sharded join):
    /// then the read stays ungated and the join wiring falls back gracefully. The refiner is
    /// installed on the read pools by readFromPool/readInOrder, and the seal is delivered to
    /// it by the SealGatedReadTransforms they build.
    /// The refiner prunes by the on-disk primary index, which describes unmasked values when a masking
    /// policy rewrites the key columns at read time, so such a read stays ungated.
    if (seal_gated_reading
        && !isParallelReadingFromReplicas()
        && !query_info.isFinal()
        && result.split_parts.layers.empty()
        && !data.hasEnabledMaskingPolicies(context))
    {
        seal_gate_refiner = std::make_shared<RuntimeFilterReadRangesRefiner>(
            storage_snapshot->metadata, context, seal_gated_reading->pk_prefix_filters);
    }

    /// The runtime filters to apply during reading. The registration alone does not mean the
    /// read-time analysis is on: the descriptors are also collected for seal-gated reading.
    /// A read gated on a filter's seal already prunes by that filter at task-cut time,
    /// granule-exact through the primary key, so its read-time index analysis would be pure
    /// overhead: it is dropped here (filters of other joins are kept).
    auto runtime_filters_for_data_read = context->getSettingsRef()[Setting::enable_join_runtime_filters_index_analysis]
        ? join_runtime_filters_for_index_analysis
        : VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor>{};
    if (seal_gate_refiner)
        std::erase_if(
            runtime_filters_for_data_read,
            [&](const auto & descr)
            {
                return std::any_of(
                    seal_gated_reading->pk_prefix_filters.begin(), seal_gated_reading->pk_prefix_filters.end(),
                    [&](const auto & gated) { return gated.filter_id == descr.filter_id; });
            });

    /// `FINAL` may prune only by a sorting key column: all row versions of a key share its value, so no version of a key
    /// that passes the filter is dropped. Erased here, because the pruning predicate is built from all the descriptors left.
    if (query_info.isFinal())
    {
        const NameSet safe_columns = getSortingKeyNamesSafeBeforeFinal(storage_snapshot);
        std::erase_if(
            runtime_filters_for_data_read,
            [&](const auto & descr)
            {
                return !std::ranges::all_of(
                    descr.getKeyInputs(), [&](const String & column) { return safe_columns.contains(column); }, &ActionsDAG::Node::result_name);
            });
    }

    /// A projection read built by `optimizeUseNormalProjections` arrives with its analysis result already
    /// computed, so `selectRangesToRead` never ran for this step and no indexes were built. The join
    /// runtime filter pruning below needs the key condition templates, so build them here on demand.
    if (!runtime_filters_for_data_read.empty() && !indexes.has_value())
        buildIndexes(
            indexes,
            query_info.filter_actions_dag.get(),
            data,
            getParts(),
            vector_search_parameters,
            top_k_filter_info,
            context,
            query_info,
            storage_snapshot->metadata,
            skip_partition_pruning);

    /// The build side registers a join runtime filter in the lookup of the thread's query context, which is not always this step's context.
    RuntimeFilterLookupPtr runtime_filter_lookup;
    if (auto query_context = CurrentThread::tryGetQueryContext(); query_context && !join_runtime_filters_for_index_analysis.empty())
        runtime_filter_lookup = query_context->getRuntimeFilterLookup();

    /// Check which indexes and statistics can prune the read by JOIN runtime filters.
    /// A masking policy rewrites columns at read time like a pending mutation, so the on-disk primary index
    /// does not describe the values the query sees and must not be used to prune granules during the read.
    const bool pending_mutations = mutations_snapshot->hasDataMutations() || mutations_snapshot->hasAlterMutations()
        || mutations_snapshot->hasPatchParts() || data.hasEnabledMaskingPolicies(context);
    RuntimeFilterPruning runtime_filter_pruning;
    if (context->getSettingsRef()[Setting::use_skip_indexes_on_data_read]
        && runtime_filter_lookup
        && !runtime_filters_for_data_read.empty()
        && !pending_mutations
        /// Parallel replicas prune too, each replica over the granules it reads with the filter it built.
        /// That filter is not always complete: exactly one side of the join is split among the replicas
        /// and the other is read in full on every replica, so for a `RIGHT` join the build side is the
        /// split one and each replica's filter covers only its own share of it. It is still safe, because
        /// every matching pair of rows meets on exactly one replica - the one that reads the split side's
        /// row - and each replica emits a disjoint share of the result. A probe granule a replica drops has
        /// no match among the build rows of that replica, and its matches with any other build rows are
        /// produced by the replica that reads them. A granule skipped this way is reported to the
        /// coordinator as read, so the work is not handed to another replica instead.
        ///
        /// Descriptors are attached by a plan optimization, so a replica has them whether it planned the
        /// query itself or optimized a plan it deserialized. A read that has none leaves
        /// `runtime_prune_primary_key` and `runtime_skip_indexes` empty below and reads its share unpruned,
        /// which costs coverage, not correctness; `make_distributed_plan` still reads that way.
        && indexes.has_value())
    {
        /// The PK path only needs the data-read safety checks above; only the secondary skip-index
        /// part is gated by use_skip_indexes (buildIndexes builds key_condition_rpn_template regardless),
        /// and under `FINAL` by use_skip_indexes_if_final as well.
        const bool collect_skip_indexes = context->getSettingsRef()[Setting::use_skip_indexes]
            && (!query_info.isFinal() || context->getSettingsRef()[Setting::use_skip_indexes_if_final]);
        const bool can_prune_by_statistics
            = MergeTreeDataSelectExecutor::canUseStatisticsForPartPruning(data, query_info, mutations_snapshot, context)
            && !MergeTreeDataSelectExecutor::hasPendingAlterOrMetadataMutations(result.parts_with_ranges, mutations_snapshot);

        /// The primary index of a part with a previous sorting key is for another primary key.
        /// Only the parts that the query reads count.
        runtime_filter_pruning = makeRuntimeFilterPruning(
            runtime_filter_lookup,
            runtime_filters_for_data_read,
            storage_snapshot->metadata,
            *data_settings,
            /*use_primary_key=*/!hasPartsToReadWithPreviousSortingKey(),
            collect_skip_indexes,
            /*part_starting_offsets_known=*/true,
            context,
            can_prune_by_statistics);

        /// A read that gets here with something to prune kept its descriptors through every rebuild of the
        /// step, which is the invariant the parallel-replicas paths kept breaking; the granule counters only
        /// move once a granule is actually examined, which depends on the coordinator's assignment and on
        /// the filter being ready, so they cannot stand in for it.
        if (runtime_filter_pruning.prunesAnything())
            ProfileEvents::increment(ProfileEvents::RuntimeFilterIndexAnalysisReads);
    }

    /// A top-K read whose threshold column is a primary key column skips granules by the primary index as the
    /// threshold tightens (see `SkipIndexReadResult::isGranuleBeyondTopKThreshold`). Same safety gates as the
    /// runtime-filter pruning above; `Nullable` and floating-point columns are left out, as NULLs and NaNs
    /// are placed by the query's NULLS FIRST/LAST rather than by the primary key order. A collated threshold
    /// (`ORDER BY s COLLATE ...`) is left out too: the primary key is in byte order, so a granule starting
    /// beyond the collated threshold can still hold a later row that collates before it. A key column in
    /// descending order (`allow_experimental_reverse_key`) is left out: the pruning reads granule bounds
    /// assuming the column ascends within a part.
    std::optional<size_t> top_k_primary_key_column_position;
    if (top_k_filter_info && top_k_filter_info->threshold_tracker
        && !top_k_filter_info->threshold_tracker->getCollator()
        && context->getSettingsRef()[Setting::use_skip_indexes_on_data_read]
        && !query_info.isFinal()
        && !pending_mutations
        && !isParallelReadingFromReplicas()
        && indexes.has_value()
        && !hasPartsToReadWithPreviousSortingKey()) /// the primary index of such a part is for another primary key
    {
        const auto & primary_key = storage_snapshot->metadata->getPrimaryKey();
        const auto & column_type = top_k_filter_info->data_type;
        /// Also nested inside `Tuple`, `Array`, ...: there too the primary key places a NULL or NaN by its own
        /// order, not by the query's NULLS FIRST/LAST.
        bool has_nulls_direction_dependent_part = anyInTypeTree(
            *column_type, [](const IDataType & type) { return type.isNullable() || isFloat(type); });
        auto it = std::find(primary_key.column_names.begin(), primary_key.column_names.end(), top_k_filter_info->column_name);
        if (it != primary_key.column_names.end() && !has_nulls_direction_dependent_part)
        {
            const size_t position = it - primary_key.column_names.begin();
            const auto reverse_flags = storage_snapshot->metadata->getSortingKeyReverseFlags();
            const bool is_reversed = position < reverse_flags.size() && reverse_flags[position];
            if (!is_reversed && position < primary_key.data_types.size() && primary_key.data_types[position]->equals(*column_type))
                top_k_primary_key_column_position = position;
        }
    }

    if (supportsSkipIndexesOnDataRead())
    {
        UsefulSkipIndexes applicable_skip_indexes = indexes->skip_indexes;

        std::erase_if(
            applicable_skip_indexes.useful_indices,
            [](const auto & idx)
            {
                /// Vector similarity indexes are not applicable on data reads.
                return idx.index->isVectorSimilarityIndex();
            });

        if (!applicable_skip_indexes.empty())
        {
            skip_index_reader = std::make_shared<MergeTreeSkipIndexReader>(
                applicable_skip_indexes,
                index_read_tasks,
                indexes->key_condition_rpn_template,
                indexes->use_skip_indexes_for_disjunctions,
                context->getIndexMarkCache(),
                context->getIndexUncompressedCache(),
                context->getVectorSimilarityIndexCache(),
                reader_settings,
                runtime_filter_pruning.key_predicate_builder,
                runtime_filter_pruning.prune_primary_key,
                runtime_filter_pruning.skip_indexes,
                runtime_filter_pruning.skip_index_filter,
                context,
                getLogger("MergeTreeSkipIndexReader"));
        }
    }

    /// Need a reader if the join runtime filter selected something to prune.
    /// The flags stay unset when the guard above bails (setting off or pending mutations).
    if (!skip_index_reader && runtime_filter_pruning.prunesAnything())
    {
        skip_index_reader = std::make_shared<MergeTreeSkipIndexReader>(
            UsefulSkipIndexes{},
            IndexReadTasks{},
            indexes->key_condition_rpn_template,
            /*use_for_disjunctions=*/false,
            context->getIndexMarkCache(),
            context->getIndexUncompressedCache(),
            context->getVectorSimilarityIndexCache(),
            reader_settings,
            runtime_filter_pruning.key_predicate_builder,
            runtime_filter_pruning.prune_primary_key,
            runtime_filter_pruning.skip_indexes,
            runtime_filter_pruning.skip_index_filter,
            context,
            getLogger("MergeTreeSkipIndexReader"));
    }

    /// Need a reader for the top-K primary key pruning as well; it has nothing to prune up front.
    if (!skip_index_reader && top_k_primary_key_column_position)
    {
        skip_index_reader = std::make_shared<MergeTreeSkipIndexReader>(
            UsefulSkipIndexes{},
            IndexReadTasks{},
            indexes->key_condition_rpn_template,
            /*use_for_disjunctions=*/false,
            context->getIndexMarkCache(),
            context->getIndexUncompressedCache(),
            context->getVectorSimilarityIndexCache(),
            reader_settings,
            MergeTreeSkipIndexReader::DynamicPredicateBuilder{},
            /*prune_primary_key=*/false,
            MergeTreeIndices{},
            MergeTreeSkipIndexReader::DynamicSkipIndexFilter{},
            context,
            getLogger("MergeTreeSkipIndexReader"));
    }

    if (skip_index_reader && runtime_filter_pruning.prune_statistics)
        skip_index_reader->setStatisticsPruning();

    if (skip_index_reader && runtime_filter_pruning.global_row_index_predicate_builder)
        skip_index_reader->setGlobalRowIndexPruning(std::move(runtime_filter_pruning.global_row_index_predicate_builder));

    if (skip_index_reader && top_k_primary_key_column_position)
        skip_index_reader->setTopKPrimaryKeyPruning(*top_k_primary_key_column_position, top_k_filter_info->threshold_tracker);

    /// A part opened before the JOIN runtime filters arrived is pruned by its tasks that start after they do.
    if (skip_index_reader && runtime_filter_pruning.filters_ready)
        skip_index_reader->setRuntimeFiltersReadyCheck(std::move(runtime_filter_pruning.filters_ready));

    /// Account SelectedRanges / SelectedMarks here, once all reader-creation paths above have
    /// run. When a read-time skip-index reader is installed (the use_skip_indexes_on_data_read
    /// path, the join runtime-filter fallback or the top-K primary key pruning), it increments these
    /// ProfileEvents itself after read-time pruning, so we must not increment the pre-pruning AnalysisResult counts here too.
    if (!skip_index_reader)
    {
        ProfileEvents::increment(ProfileEvents::SelectedRanges, result.selected_ranges);
        ProfileEvents::increment(ProfileEvents::SelectedMarks, result.selected_marks);
    }

    if (!projection_index_read_desc.read_ranges.empty())
    {
        auto empty_mutations_snapshot = mutations_snapshot->cloneEmpty();
        const auto & query_settings = context->getSettingsRef();
        PartRangesReadInfo info(result.parts_with_ranges, query_settings, *data_settings);
        PoolSettings pool_settings{
            .threads = 1,
            .sum_marks = info.sum_marks,
            .min_marks_for_concurrent_read = info.min_marks_for_concurrent_read,
            .preferred_block_size_bytes = query_settings[Setting::preferred_block_size_bytes],
            .use_uncompressed_cache = info.use_uncompressed_cache,
            .use_columns_cache = info.use_columns_cache,
            .use_const_size_tasks_for_remote_reading = query_settings[Setting::merge_tree_use_const_size_tasks_for_remote_reading],
            .total_query_nodes = 1,
        };

        ProjectionIndexReaderByName readers;

        /// The projection parts are not covered by `canReadPrewhereColumnsAhead`.
        auto projection_reader_settings = reader_settings;
        projection_reader_settings.read_ahead_prewhere_columns = false;

        /// Create a reader for each projection index based on its metadata and prewhere info.
        for (const auto & read_info : projection_index_read_desc.read_infos)
        {
            readers.emplace(
                read_info.projection->name,
                SingleProjectionIndexReader(
                    std::make_shared<MergeTreeReadPoolProjectionIndex>(
                        empty_mutations_snapshot,
                        std::make_shared<StorageSnapshot>(storage_snapshot->storage, read_info.projection->metadata),
                        read_info.prewhere_info,
                        actions_settings,
                        projection_reader_settings,
                        read_info.prewhere_info->prewhere_actions.getRequiredColumnsNames(),
                        pool_settings,
                        block_size,
                        context),
                    read_info.prewhere_info,
                    actions_settings,
                    projection_reader_settings));
        }

        projection_index_reader = std::make_shared<MergeTreeProjectionIndexReader>(
            std::move(readers),
            info.min_rows_for_concurrent_read,
            info.min_bytes_for_concurrent_read,
            query_settings[Setting::merge_tree_min_read_task_size]);
    }

    MergeTreeProjectionIndexReader * projection_index_reader_ptr = projection_index_reader.get();

    if (skip_index_reader || projection_index_reader)
    {
        MergeTreeIndexReadResultPoolPtr index_read_result_pool
            = std::make_shared<MergeTreeIndexReadResultPool>(std::move(skip_index_reader), std::move(projection_index_reader));

        RangesByIndex read_ranges;
        PartRemainingMarks part_remaining_marks;

        for (const auto & ranges : result.parts_with_ranges)
        {
            read_ranges.emplace(
                ranges.part_index_in_query,
                SkipIndexReadInput{ranges.ranges, ranges.read_hints, ranges.part_starting_offset_in_query});
            part_remaining_marks.emplace(ranges.part_index_in_query, ranges.getMarksCount());
        }

        index_build_context = std::make_shared<MergeTreeIndexBuildContext>(
            std::move(read_ranges),
            std::move(projection_index_read_desc.read_ranges),
            std::move(index_read_result_pool),
            std::move(part_remaining_marks));

        /// Unset by `setEvaluateSkipIndexesPerTask` for a pool whose tasks evaluate the indexes over their own ranges.
        index_build_context->needs_analyzed_ranges = result.index_analysis_was_already_done_on_initiator
            && index_build_context->index_reader_pool->hasSkipIndexReader();
    }

    const size_t parts_to_read = result.parts_with_ranges.size();
    query_condition_cache_read_ranges = result.query_condition_cache_read_ranges;

    Pipe pipe;
    if (output_each_partition_through_separate_port)
        pipe = groupStreamsByPartition(result, index_build_context, result_projection);
    else
        pipe = spreadMarkRanges(std::move(result.parts_with_ranges), index_build_context, requested_num_streams, result, result_projection);

    if (projection_index_reader_ptr)
    {
        /// The threads waiting for the projection index of a part help read it. They are executor threads of this read unless
        /// the refiner or the IO pool builds the index; with `max_threads_for_indexes` the read also stays on one thread.
        const auto & query_settings = context->getSettingsRef();
        size_t streams = pipe.numOutputPorts();
        if (streams > parts_to_read && !query_settings[Setting::use_indexes_refiner_in_read_pools]
            && !reader_settings.use_asynchronous_read_from_pool && query_settings[Setting::max_threads_for_indexes] == 0)
            projection_index_reader_ptr->setMaxThreadsPerPart(std::min(streams, settings.max_threads));
    }

    for (const auto & processor : pipe.getProcessors())
        processor->setStorageLimits(query_info.storage_limits);

    if (pipe.empty())
    {
        pipeline.init(createEmptyPipe(num_streams_when_nothing_to_read));
        return;
    }

    /// The filters added here belong to the query this read was planned in, which can have its own `SETTINGS`.
    const bool optimize_constant_columns_after_filter = context->getSettingsRef()[Setting::optimize_constant_columns_after_filter];

    if (result.sampling.use_sampling)
    {
        auto sampling_actions = std::make_shared<ExpressionActions>(result.sampling.filter_expression->clone());
        pipe.addSimpleTransform([&](const SharedHeader & header)
        {
            return std::make_shared<FilterTransform>(
                header,
                sampling_actions,
                result.sampling.filter_function->getColumnName(),
                false,
                /*on_totals_=*/ false,
                /*rows_filtered_=*/ nullptr,
                /*condition_=*/ std::nullopt,
                /*update_row_numbers_info_=*/ false,
                optimize_constant_columns_after_filter);
        });
    }

    /// apply row policy after FINAL if needed (must be applied before prewhere)
    auto add_deferred_filter = [&pipe, optimize_constant_columns_after_filter](ActionsDAG filter_dag, const String & column_name, bool remove_column)
    {
        NameSet input_names;
        for (const auto * input : filter_dag.getInputs())
            input_names.insert(input->result_name);
        restoreDAGInputs(filter_dag, input_names);

        /// The filter column can be a source column, which the stream must keep for the rest of the query.
        if (input_names.contains(column_name))
            remove_column = false;

        auto actions = std::make_shared<ExpressionActions>(std::move(filter_dag));
        pipe.addSimpleTransform([&, actions, remove_column](const SharedHeader & header)
        {
            return std::make_shared<FilterTransform>(
                header,
                actions,
                column_name,
                remove_column,
                /*on_totals_=*/ false,
                /*rows_filtered_=*/ nullptr,
                /*condition_=*/ std::nullopt,
                /*update_row_numbers_info_=*/ false,
                optimize_constant_columns_after_filter);
        });
    };

    if (deferred_row_level_filter)
        add_deferred_filter(
            deferred_row_level_filter->actions.clone(),
            deferred_row_level_filter->column_name,
            deferred_row_level_filter->do_remove_column);

    /// apply deferred PREWHERE after row policy
    if (deferred_prewhere_info)
        add_deferred_filter(
            deferred_prewhere_info->prewhere_actions.clone(),
            deferred_prewhere_info->prewhere_column_name,
            deferred_prewhere_info->remove_prewhere_column);

    Block cur_header = pipe.getHeader();

    auto append_actions = [&result_projection](ActionsDAG actions)
    {
        if (!result_projection)
            result_projection = std::move(actions);
        else
            result_projection = ActionsDAG::merge(std::move(*result_projection), std::move(actions));
    };

    if (result_projection)
        cur_header = result_projection->updateHeader(cur_header);

    /// Extra columns may be returned (for example, if sampling is used).
    /// Convert pipe to step header structure.
    if (!isCompatibleHeader(cur_header, *getOutputHeader()))
    {
        auto converting = ActionsDAG::makeConvertingActions(
            cur_header.getColumnsWithTypeAndName(),
            getOutputHeader()->getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Name,
            context);

        append_actions(std::move(converting));
    }

    if (result_projection)
    {
        auto projection_actions = std::make_shared<ExpressionActions>(std::move(*result_projection));
        pipe.addSimpleTransform([&](const SharedHeader & header)
        {
            return std::make_shared<ExpressionTransform>(header, projection_actions);
        });
    }

    /// Some extra columns could be added by sample/final/in-order/etc
    /// Remove them from header if not needed.
    if (!blocksHaveEqualStructure(pipe.getHeader(), *getOutputHeader()))
    {
        auto convert_actions_dag = ActionsDAG::makeConvertingActions(
            pipe.getHeader().getColumnsWithTypeAndName(),
            getOutputHeader()->getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Name,
            context,
            true);

        auto converting_dag_expr = std::make_shared<ExpressionActions>(std::move(convert_actions_dag));

        pipe.addSimpleTransform([&](const SharedHeader & header)
        {
            return std::make_shared<ExpressionTransform>(header, converting_dag_expr);
        });
    }

    for (const auto & processor : pipe.getProcessors())
        processors.emplace_back(processor);

    pipeline.init(std::move(pipe));

    /// If the actual number of streams is less than what was originally requested,
    /// the read step deliberately reduced streams (e.g. because data is small).
    /// Downstream steps like AggregatingStep use this to avoid expanding the pipeline
    /// back to max_threads, which would create overhead from mostly-empty streams.
    /// Don't set this flag for read-in-order: the stream count there is determined
    /// by the number of parts and ordering requirements, not by data size.
    /// After merge-sort, the pipeline will have 1 stream, and AggregatingStep
    /// should still expand it to max_threads.
    if (pipeline.getNumStreams() < requested_num_streams && !reader_settings.read_in_order)
        pipeline.setReadStreamCountWasReduced(true);

    pipeline.addContext(context);
    // Attach QueryIdHolder if needed
    if (query_id_holder)
        pipeline.setQueryIdHolder(std::move(query_id_holder));
}

static const char * readTypeToString(ReadFromMergeTree::ReadType type)
{
    switch (type)
    {
        case ReadFromMergeTree::ReadType::Default:
            return "Default";
        case ReadFromMergeTree::ReadType::InOrder:
            return "InOrder";
        case ReadFromMergeTree::ReadType::InReverseOrder:
            return "InReverseOrder";
        case ReadFromMergeTree::ReadType::ParallelReplicas:
            return "Parallel";
    }
}

void ReadFromMergeTree::describeActions(FormatSettings & format_settings) const
{
    const auto & result = getAnalysisResult();
    std::string prefix = format_settings.detail_prefix;
    std::string_view read_type_label = format_settings.pretty ? "Read type: " : "ReadType: ";
    format_settings.out << prefix << read_type_label << readTypeToString(result.read_type) << '\n';

    if (isQueryWithFinal())
        format_settings.out << prefix << "FINAL: 1\n";

    if (!result.index_stats.empty())
    {
        std::string_view delimiter = format_settings.pretty ? " | " : "\n";
        format_settings.out << prefix << "Parts: " << result.index_stats.back().num_parts_after << delimiter;
        format_settings.out << (format_settings.pretty ? "" : prefix) << "Granules: " << result.index_stats.back().num_granules_after << '\n';
    }

    if (output_each_partition_through_separate_port)
        format_settings.out << prefix << "Read each partition through separate port: 1\n";

    if (format_settings.pretty)
        QueryPlanFormat::formatOutputColumns(format_settings.pretty_names, format_settings.out, *this, prefix);

    if (query_info.prewhere_info || query_info.row_level_filter)
    {
        if (!format_settings.pretty)
        {
            format_settings.out << prefix << "Prewhere info" << '\n';
            if (query_info.prewhere_info)
                format_settings.out << prefix << "Need filter: " << query_info.prewhere_info->need_filter << '\n';

            prefix.push_back(format_settings.indent_char);
            prefix.push_back(format_settings.indent_char);
        }
    }

    if (query_info.prewhere_info)
    {
        const auto pretty_expression = format_settings.pretty
            ? QueryPlanFormat::formatColumnPretty(query_info.prewhere_info->prewhere_column_name, format_settings.pretty_names)
            : String{};

        if (!format_settings.pretty || !pretty_expression.empty())
        {
            format_settings.out << prefix << "Prewhere filter" << '\n';
            format_settings.out << prefix << "Prewhere filter column: "
                                << (format_settings.pretty ? pretty_expression : query_info.prewhere_info->prewhere_column_name);
            if (!format_settings.pretty && query_info.prewhere_info->remove_prewhere_column)
                format_settings.out << " (removed)";
            format_settings.out << '\n';
        }

        if (format_settings.pretty)
        {
            const auto annotation = QueryPlanFormat::getColumnAnnotation(query_info.prewhere_info->prewhere_column_name, format_settings);
            if (!annotation.empty())
                format_settings.out << prefix << annotation << '\n';
        }

        if (!format_settings.compact)
        {
            auto expression = std::make_shared<ExpressionActions>(query_info.prewhere_info->prewhere_actions.clone());
            expression->describeActions(format_settings.out, prefix);
        }
    }

    if (query_info.row_level_filter)
    {
        const auto pretty_expression = format_settings.pretty
            ? QueryPlanFormat::formatColumnPretty(query_info.row_level_filter->column_name, format_settings.pretty_names)
            : String{};

        if (!format_settings.pretty || !pretty_expression.empty())
        {
            format_settings.out << prefix << "Row level filter" << '\n';
            format_settings.out << prefix << "Row level filter column: "
                                << (format_settings.pretty ? pretty_expression : query_info.row_level_filter->column_name);
            if (!format_settings.pretty && query_info.row_level_filter->do_remove_column)
                format_settings.out << " (removed)";
            format_settings.out << '\n';
        }

        if (format_settings.pretty)
        {
            const auto annotation = QueryPlanFormat::getColumnAnnotation(query_info.row_level_filter->column_name, format_settings);
            if (!annotation.empty())
                format_settings.out << prefix << annotation << '\n';
        }

        if (!format_settings.compact)
        {
            auto expression = std::make_shared<ExpressionActions>(query_info.row_level_filter->actions.clone());
            expression->describeActions(format_settings.out, prefix);
        }
    }

    if (deferred_prewhere_info || deferred_row_level_filter)
    {
        format_settings.out << prefix << "Deferred filters (applied after FINAL)" << '\n';
        if (deferred_row_level_filter)
        {
            format_settings.out << prefix << "  Deferred row level filter column: "
                                << QueryPlanFormat::formatColumnPretty(deferred_row_level_filter->column_name, format_settings.pretty_names)
                                << '\n';
            const auto annotation = QueryPlanFormat::getColumnAnnotation(deferred_row_level_filter->column_name, format_settings);
            if (!annotation.empty())
                format_settings.out << prefix << "  " << annotation << '\n';
        }
        if (deferred_prewhere_info)
        {
            format_settings.out << prefix << "  Deferred prewhere filter column: "
                                << QueryPlanFormat::formatColumnPretty(
                                       deferred_prewhere_info->prewhere_column_name, format_settings.pretty_names)
                                << '\n';
            const auto annotation = QueryPlanFormat::getColumnAnnotation(deferred_prewhere_info->prewhere_column_name, format_settings);
            if (!annotation.empty())
                format_settings.out << prefix << "  " << annotation << '\n';
        }
    }

    if (virtual_row_conversion)
    {
        format_settings.out << prefix << "Virtual row conversions" << '\n';
        if (!format_settings.compact)
            virtual_row_conversion->describeActions(format_settings.out, prefix);
    }
}

void ReadFromMergeTree::describeActions(JSONBuilder::JSONMap & map) const
{
    const auto & result = getAnalysisResult();
    map.add("Read Type", readTypeToString(result.read_type));
    if (isQueryWithFinal())
        map.add("FINAL", true);
    if (!result.index_stats.empty())
    {
        map.add("Parts", result.index_stats.back().num_parts_after);
        map.add("Granules", result.index_stats.back().num_granules_after);
    }

    if (output_each_partition_through_separate_port)
        map.add("Read each partition through separate port", true);

    std::unique_ptr<JSONBuilder::JSONMap> prewhere_info_map;
    if (query_info.prewhere_info || query_info.row_level_filter)
    {
        prewhere_info_map = std::make_unique<JSONBuilder::JSONMap>();
        if (query_info.prewhere_info)
            prewhere_info_map->add("Need filter", query_info.prewhere_info->need_filter);
    }

    if (query_info.prewhere_info)
    {
        std::unique_ptr<JSONBuilder::JSONMap> prewhere_filter_map = std::make_unique<JSONBuilder::JSONMap>();
        prewhere_filter_map->add("Prewhere filter column", query_info.prewhere_info->prewhere_column_name);
        prewhere_filter_map->add("Prewhere filter remove filter column", query_info.prewhere_info->remove_prewhere_column);
        auto expression = std::make_shared<ExpressionActions>(query_info.prewhere_info->prewhere_actions.clone());
        prewhere_filter_map->add("Prewhere filter expression", expression->toTree());

        prewhere_info_map->add("Prewhere filter", std::move(prewhere_filter_map));
    }

    if (query_info.row_level_filter)
    {
        std::unique_ptr<JSONBuilder::JSONMap> row_level_filter_map = std::make_unique<JSONBuilder::JSONMap>();
        row_level_filter_map->add("Row level filter column", query_info.row_level_filter->column_name);
        auto expression = std::make_shared<ExpressionActions>(query_info.row_level_filter->actions.clone());
        row_level_filter_map->add("Row level filter expression", expression->toTree());

        prewhere_info_map->add("Row level filter", std::move(row_level_filter_map));
    }

    if (prewhere_info_map)
        map.add("Prewhere info", std::move(prewhere_info_map));

    if (deferred_prewhere_info || deferred_row_level_filter)
    {
        auto deferred_map = std::make_unique<JSONBuilder::JSONMap>();
        if (deferred_row_level_filter)
            deferred_map->add("Deferred row level filter column", deferred_row_level_filter->column_name);
        if (deferred_prewhere_info)
            deferred_map->add("Deferred prewhere filter column", deferred_prewhere_info->prewhere_column_name);
        map.add("Deferred filters (applied after FINAL)", std::move(deferred_map));
    }

    if (virtual_row_conversion)
        map.add("Virtual row conversions", virtual_row_conversion->toTree());
}

void ReadFromMergeTree::describeIndexes(FormatSettings & format_settings) const
{
    const auto & result = getAnalysisResult();
    const auto & index_stats = result.index_stats;

    const std::string & prefix = format_settings.detail_prefix;
    if (!index_stats.empty())
    {
        /// Do not print anything if no indexes is applied.
        if (index_stats.size() == 1 && index_stats.front().type == IndexType::None)
            return;

        std::string indent(format_settings.base_indent, format_settings.indent_char);
        format_settings.out << prefix << "Indexes:\n";

        for (size_t i = 0; i < index_stats.size(); ++i)
        {
            const auto & stat = index_stats[i];
            if (stat.type == IndexType::None)
                continue;

            format_settings.out << prefix << indent << toString(stat.type) << '\n';

            if (!stat.name.empty())
                format_settings.out << prefix << indent << indent << "Name: " << stat.name << '\n';

            if (!stat.description.empty())
                format_settings.out << prefix << indent << indent << "Description: " << stat.description << '\n';

            if (!stat.used_keys.empty())
            {
                format_settings.out << prefix << indent << indent << "Keys:" << '\n';
                for (const auto & used_key : stat.used_keys)
                    format_settings.out << prefix << indent << indent << indent << used_key << '\n';
            }

            if (!stat.condition.empty())
                format_settings.out << prefix << indent << indent << "Condition: " << stat.condition << '\n';

            format_settings.out << prefix << indent << indent << "Parts: " << stat.num_parts_after;
            if (i)
                format_settings.out << '/' << index_stats[i - 1].num_parts_after;
            format_settings.out << '\n';

            format_settings.out << prefix << indent << indent << "Granules: " << stat.num_granules_after;
            if (i)
                format_settings.out << '/' << index_stats[i - 1].num_granules_after;
            format_settings.out << '\n';

            auto search_algorithm = toString(stat.search_algorithm);
            if (!search_algorithm.empty())
                format_settings.out << prefix << indent << indent << "Search Algorithm: " << search_algorithm << "\n";

            if (!stat.distributed.empty())
            {
                format_settings.out << prefix << indent << indent << "Distributed:" << '\n';
                for (const auto & node_stat : stat.distributed)
                {
                    format_settings.out << prefix << indent << indent << indent << "Address: " << node_stat.address << '\n';
                    format_settings.out << prefix << indent << indent << indent << "Parts send: " << node_stat.num_parts_send << '\n';
                    format_settings.out << prefix << indent << indent << indent << "Parts received: " << node_stat.num_parts_received << '\n';
                    format_settings.out << prefix << indent << indent << indent << "Granules send: " << node_stat.num_granules_send << '\n';
                    format_settings.out << prefix << indent << indent << indent << "Granules received: " << node_stat.num_granules_received << '\n';
                }
            }
        }

        format_settings.out << prefix << indent << "Ranges: " << result.selected_ranges << '\n';
    }
}

void ReadFromMergeTree::describeIndexes(JSONBuilder::JSONMap & map) const
{
    if (auto indexes_json = indexStatsToJSON(getIndexStats()))
        map.add("Indexes", std::move(indexes_json));
}

void ReadFromMergeTree::describeProjections(FormatSettings & format_settings) const
{
    const auto & result = getAnalysisResult();
    const auto & projection_stats = result.projection_stats;

    const std::string & prefix = format_settings.detail_prefix;
    if (!projection_stats.empty())
    {
        std::string indent(format_settings.base_indent, format_settings.indent_char);
        format_settings.out << prefix << "Projections:\n";

        for (const auto & stat : projection_stats)
        {
            format_settings.out << prefix << indent << "Name: " << stat.name << '\n';

            if (!stat.description.empty())
                format_settings.out << prefix << indent << indent << "Description: " << stat.description << '\n';

            if (!stat.condition.empty())
                format_settings.out << prefix << indent << indent << "Condition: " << stat.condition << '\n';

            auto search_algorithm = toString(stat.search_algorithm);
            if (!search_algorithm.empty())
                format_settings.out << prefix << indent << indent << "Search Algorithm: " << search_algorithm << "\n";

            format_settings.out << prefix << indent << indent << "Parts: " << stat.selected_parts;
            format_settings.out << '\n';

            format_settings.out << prefix << indent << indent << "Marks: " << stat.selected_marks;
            format_settings.out << '\n';

            format_settings.out << prefix << indent << indent << "Ranges: " << stat.selected_ranges;
            format_settings.out << '\n';

            format_settings.out << prefix << indent << indent << "Rows: " << stat.selected_rows;
            format_settings.out << '\n';

            format_settings.out << prefix << indent << indent << "Filtered Parts: " << stat.filtered_parts;
            format_settings.out << '\n';
        }
    }
}

void ReadFromMergeTree::describeProjections(JSONBuilder::JSONMap & map) const
{
    if (auto projections_json = projectionStatsToJSON(getProjectionStats()))
        map.add("Projections", std::move(projections_json));
}

const ReadFromMergeTree::IndexStats & ReadFromMergeTree::getIndexStats() const
{
    return getAnalysisResult().index_stats;
}

const ReadFromMergeTree::ProjectionStats & ReadFromMergeTree::getProjectionStats() const
{
    return getAnalysisResult().projection_stats;
}

void ReadFromMergeTree::clearParallelReadingExtension()
{
    if (!is_parallel_reading_from_replicas)
        return;

    is_parallel_reading_from_replicas = false;
    all_ranges_callback.reset();
    read_task_callback.reset();
}

std::shared_ptr<ParallelReadingExtension> ReadFromMergeTree::getParallelReadingExtension()
{
    if (!is_parallel_reading_from_replicas)
        return nullptr;

    chassert(all_ranges_callback.has_value() && read_task_callback.has_value());
    const auto & client_info = context->getClientInfo();
    return std::make_shared<ParallelReadingExtension>(
        all_ranges_callback.value(),
        read_task_callback.value(),
        number_of_current_replica.value_or(client_info.number_of_current_replica),
        getReplicasCountForParallelReading(),
        getParallelReplicasStreamId());
}

bool ReadFromMergeTree::announceEmptyReadRangesToCoordinatorIfInitiator(std::optional<CoordinationMode> mode)
{
    if (!isParallelReplicasLocalPlanForInitiator())
        return false;

    const auto & client_info = context->getClientInfo();

    auto extension = ParallelReadingExtension{
        all_ranges_callback.value(),
        read_task_callback.value(),
        number_of_current_replica.value_or(client_info.number_of_current_replica),
        getReplicasCountForParallelReading(),
        getParallelReplicasStreamId()};

    auto get_coordination_mode = [&]
    {
        if (!query_info.input_order_info)
            return CoordinationMode::Default;

        if (!query_info.input_order_info->direction)
            return CoordinationMode::Default;

        return query_info.input_order_info->direction > 0
            ? CoordinationMode::WithOrder
            : CoordinationMode::ReverseOrder;
    };
    // The announcement has no parts to read, so only the coordination mode matters
    std::ignore = extension.sendInitialRequest(
        mode.value_or(get_coordination_mode()), /*description=*/{}, /*mark_segment_size=*/1, /*min_marks_per_request=*/1, /*wants_analyzed_ranges=*/false);
    return true;
}

void ReadFromMergeTree::createReadTasksForTextIndex(IndexReadTasks text_index_read_tasks, const Names & removed_columns)
{
    index_read_tasks = std::move(text_index_read_tasks);

    if (index_read_tasks.empty())
        return;

    for (const auto & column_name : removed_columns)
    {
        auto it = std::ranges::find(all_column_names, column_name);
        all_column_names.erase(it);
    }

    /// We have to recreate virtual columns and storage snapshot to add new virtual columns for reading from text index.
    auto new_metadata = StorageInMemoryMetadata::clone(storage_snapshot->metadata);

    for (const auto & [index_name, index_task] : index_read_tasks)
    {
        for (const auto & column : index_task.columns)
        {
            auto it = std::ranges::find(all_column_names, column.name);
            if (it != all_column_names.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} already added for reading", column.name);

            VirtualColumnDescription virtual_column(column.name, column.type, /*codec=*/ nullptr, /*comment=*/ index_name, VirtualsKind::Ephemeral, VirtualsMaterializationPlace::Reader, /*deterministic_=*/ true);
            virtual_column.default_desc.kind = ColumnDefaultKind::Default;
            virtual_column.default_desc.expression = column.default_expression;

            all_column_names.push_back(column.name);
            new_metadata->virtuals.add(std::move(virtual_column));
        }
    }

    /// Keeps `data`: the read pool resolves delete bitmaps through it.
    storage_snapshot = storage_snapshot->clone(std::move(new_metadata), storage_snapshot->data);

    if (output_header != nullptr)
    {
        output_header = std::make_shared<const Block>(MergeTreeSelectProcessor::transformHeader(
            storage_snapshot->getSampleBlockForColumns(all_column_names),
            query_info.row_level_filter,
            query_info.prewhere_info));
    }

    if (analyzed_result_ptr)
    {
        analyzed_result_ptr->column_names_to_read = all_column_names;
    }

    required_source_columns = all_column_names;
}

void ReadFromMergeTree::setTopKColumn(const TopKFilterInfo & top_k_filter_info_)
{
    top_k_filter_info = top_k_filter_info_;

    /// The query condition cache for `ORDER BY ... LIMIT N` (TopK) reads is gated behind the
    /// `use_query_condition_cache_for_top_k` setting (enabled by default). When it is off, turn the
    /// cache off for this read: a TopK read can drop granules during execution depending on the running
    /// `__topKFilter` threshold, so writing threshold-oblivious QCC entries is unsound.
    /// Use `allow_query_condition_cache` rather than mutating `reader_settings` directly: it is the
    /// step's persistent "this read must not use the cache" flag, it is carried over by `clone`, and it
    /// disables the cache both for index analysis (`selectRangesToReadImpl`) and for the reader
    /// (`initializePipeline` derives `reader_settings.use_query_condition_cache` from it).
    if (!context->getSettingsRef()[Setting::use_query_condition_cache_for_top_k])
        disableQueryConditionCache();

    /// A TopK granule-skip decision recorded for one part is computed against the running
    /// `__topKFilter` threshold, which is derived from the rows of *all* parts the query reads.
    /// The query condition cache key is `(table_uuid, part_name, condition_hash)`, so an entry
    /// written for a part stays matchable as long as that part keeps its name - even after a
    /// *different* part is dropped or mutated and the threshold that made the granule skippable
    /// no longer holds. Fold a hash of the whole part-set snapshot into the salt so that any
    /// change to the set of parts read (`DROP PARTITION`, mutation, merge, new `INSERT`) yields a
    /// fresh key and the now-stale decisions of the unchanged parts are never reused.
    SipHash parts_hash;
    for (const auto & part_with_ranges : getParts())
    {
        const auto & data_part = part_with_ranges.data_part;
        if (data_part->isProjectionPart())
        {
            /// Projection parts are all named after their projection. Use the same
            /// `parent_part:projection` identity as the query condition cache key, so
            /// a change to one projection's parent part invalidates the snapshot.
            parts_hash.update(data_part->getParentPartName());
            parts_hash.update(":");
        }
        parts_hash.update(data_part->name);
    }

    /// `size_t` (not `UInt64`) so `boost::hash_combine` binds its seed argument on platforms where
    /// they differ (e.g. Apple, where `size_t` is `unsigned long` but `UInt64` is `unsigned long long`).
    size_t combined_hash = top_k_filter_info->condition_hash;
    boost::hash_combine(combined_hash, parts_hash.get64());
    top_k_filter_info->condition_hash = combined_hash;
}

bool ReadFromMergeTree::isSkipIndexAvailableForTopK(const String & sort_column) const
{
    const auto & all_indexes = storage_snapshot->metadata->getSecondaryIndices();

    if (all_indexes.empty())
        return false;

    for (const auto & index : all_indexes)
    {
        if (index.isSimpleSingleColumnIndex() && index.type == "minmax" && index.column_names[0] == sort_column)
            return true;
    }
    return false;
}


ReadFromMergeTree::PartsForPrewhere ReadFromMergeTree::getPartsForPrewhere(const Names * selectivity_estimator_columns) const
{
    const auto & settings = getContext()->getSettingsRef();
    const UInt64 min_marks_per_part_to_load_statistics = settings[Setting::min_marks_per_part_to_load_statistics];

    /// Statistics that are already in memory cost nothing, so only the parts whose statistics would be loaded count.
    auto min_marks_to_load_statistics = [&](const RangesInDataParts & parts) -> size_t
    {
        if (!selectivity_estimator_columns || !min_marks_per_part_to_load_statistics)
            return 0;
        const NameSet columns(selectivity_estimator_columns->begin(), selectivity_estimator_columns->end());
        const auto statistics_cache = getContext()->getStatisticsCache();
        return MergeTreeDataSelectExecutor::getMinMarksToLoadStatistics(
            min_marks_per_part_to_load_statistics,
            std::ranges::count_if(
                parts, [&](const RangesInDataPart & part) { return !part.data_part->areStatisticsCached(columns, statistics_cache.get()); }));
    };

    if (analyzed_result_ptr)
    {
        const auto & parts = getParts();
        return {parts, analyzed_result_ptr->selected_marks >= min_marks_to_load_statistics(parts)};
    }

    if (!indexes)
        return {getParts(), true};

    /// Share all part filters with `selectRangesToRead`, including the snapshot boundary and statistics.
    /// Keep this snapshot temporary: `PREWHERE` optimization can still change filters,
    /// so execution must filter again with the final conditions.
    IndexStats unused_stats;
    PartsForPrewhere res;
    res.parts = MergeTreeDataSelectExecutor::filterParts(
        getParts(), *indexes, getStorageMetadata(), data, getContext(),
        max_block_numbers_to_read.get(), log, unused_stats);

    /// Pruning parts decides by itself whether the read is large enough to load statistics.
    /// It prunes the parts whose statistics are in memory regardless, before the primary key is probed below.
    RangesInDataParts parts_with_deferred_statistics;
    NameSet deferred_statistics_columns;
    res.parts = MergeTreeDataSelectExecutor::filterPartsByStatistics(
        res.parts, getStorageMetadata(), query_info, mutations_snapshot, indexes->key_condition,
        min_marks_per_part_to_load_statistics, getContext(), log, unused_stats, &parts_with_deferred_statistics,
        &deferred_statistics_columns, indexes->primary_key_probe_cache.get());

    if (!selectivity_estimator_columns || !settings[Setting::use_statistics] || !getStorageMetadata()->hasStatistics())
    {
        res.use_statistics = false;
        return res;
    }

    /// The range analysis has not run yet. Bound the number of marks to read by the primary key, to not
    /// load statistics for a read that is cheaper than loading them.
    res.use_statistics = !MergeTreeDataSelectExecutor::hasFewerMarksToReadThan(
        res.parts, getStorageMetadata(), indexes->key_condition, min_marks_to_load_statistics(res.parts), settings, log,
        indexes->primary_key_probe_cache.get());

    /// The statistics are loaded for ordering the conditions anyway, so prune the parts whose statistics
    /// were not loaded above as well, if ordering loads every statistic their pruning needs. The others were checked above.
    if (res.use_statistics && !parts_with_deferred_statistics.empty()
        && std::ranges::all_of(deferred_statistics_columns, [&](const String & column)
            { return std::ranges::find(*selectivity_estimator_columns, column) != selectivity_estimator_columns->end(); }))
    {
        const auto kept_parts = MergeTreeDataSelectExecutor::filterPartsByStatistics(
            parts_with_deferred_statistics, getStorageMetadata(), query_info, mutations_snapshot, /*key_condition=*/nullptr,
            /*min_marks_per_part_to_load_statistics=*/0, getContext(), log, unused_stats);

        if (kept_parts.size() < parts_with_deferred_statistics.size())
        {
            UnorderedSetWithMemoryTracking<const IMergeTreeDataPart *> pruned;
            for (const auto & part : parts_with_deferred_statistics)
                pruned.insert(part.data_part.get());
            for (const auto & part : kept_parts)
                pruned.erase(part.data_part.get());

            std::erase_if(res.parts, [&](const RangesInDataPart & part) { return pruned.contains(part.data_part.get()); });
        }
    }

    return res;
}

IStorage::ColumnSizeByName ReadFromMergeTree::getColumnSizesForPrewhere(
    const Names & columns, const RangesInDataParts & parts) const
{
    const bool calculate_subcolumn_sizes
        = getContext()->getSettingsRef()[Setting::allow_calculating_subcolumns_sizes_for_merge_tree_reading];

    /// Filtering and index analysis only ever remove whole parts from the snapshot, so an equal count means
    /// the same part set. Nothing was pruned: keep the table-wide estimate the storage already caches instead
    /// of measuring every part and column again, exactly as before pruned parts were taken into account.
    const size_t parts_before_pruning = analyzed_result_ptr ? analyzed_result_ptr->total_parts : prepared_parts->size();
    if (parts.size() == parts_before_pruning)
        return data.getColumnSizes(columns, calculate_subcolumn_sizes);

    const auto & table_columns = getStorageMetadata()->getColumns();
    IStorage::ColumnSizeByName result;
    if (calculate_subcolumn_sizes)
    {
        MergeTreeData::DataPartsVector data_parts;
        data_parts.reserve(parts.size());
        for (const auto & part : parts)
            data_parts.push_back(part.data_part);
        MergeTreeData::addColumnSizesOfParts(
            data_parts, columns, table_columns, /* with_columns = */ true, getContext()->getSettingsRef()[Setting::max_threads], result);
    }
    else
    {
        for (const auto & part : parts)
        {
            for (const auto & column_name : columns)
            {
                if (const auto column = part.data_part->tryGetColumnForTable(column_name, table_columns))
                    result[column_name].add(part.data_part->getColumnSize(column->getNameInStorage()));
            }
        }
    }

    /// `Compact` parts do not publish per-column sizes, so a selection made only of them measures nothing,
    /// while the wide parts that were pruned away would still describe the relative column sizes.
    /// Keep the table-wide estimate in that case, exactly as when no parts are pruned.
    const bool nothing_measured = std::ranges::all_of(result, [](const auto & entry) { return entry.second.data_compressed == 0; });
    if (!parts.empty() && nothing_measured)
        return data.getColumnSizes(columns, calculate_subcolumn_sizes);

    return result;
}

bool ReadFromMergeTree::canEstimateFromStatistics() const
{
    /// Reading statistics files can increase query latencies, so check the in-memory metadata first.
    if (!getStorageMetadata()->hasStatistics() || !getContext()->getSettingsRef()[Setting::use_statistics])
        return false;

    /// The statistics also describe the rows a row policy hides, so estimates made from them would reveal their values,
    /// see `filterPartsByStatistics`.
    return !query_info.row_level_filter && !getEffectiveRowPolicyFilter(data, getContext());
}

ConditionSelectivityEstimatorPtr ReadFromMergeTree::getConditionSelectivityEstimator(
    const Names & required_columns, const RangesInDataParts & parts) const
{
    if (!canEstimateFromStatistics())
        return nullptr;
    return data.getConditionSelectivityEstimator(parts, required_columns, getContext());
}

ConditionSelectivityEstimatorPtr ReadFromMergeTree::getConditionSelectivityEstimatorForPrewhere(
    const Names & required_columns, const ActionsDAG::Node * predicate) const
{
    if (analyzed_result_ptr || indexes)
        return getConditionSelectivityEstimator(required_columns);

    if (!canEstimateFromStatistics())
        return nullptr;

    const auto & settings = getContext()->getSettingsRef();

    /// Statistics-only plans have not built indexes yet. Analyze the scalar predicate
    /// without executing `IN` subqueries, which belong to the actual execution plan.
    auto parts = filterPartsForStatistics(getParts(), predicate, data, getStorageMetadata(), getContext(), skip_partition_pruning);

    /// Without the primary key analysis, only the total number of marks bounds the read, see `min_marks_per_part_to_load_statistics`.
    /// Statistics that are already in memory cost nothing, so only the parts whose statistics would be loaded count.
    if (const UInt64 min_marks_per_part = settings[Setting::min_marks_per_part_to_load_statistics])
    {
        const NameSet columns(required_columns.begin(), required_columns.end());
        const auto statistics_cache = getContext()->getStatisticsCache();
        const size_t min_marks = MergeTreeDataSelectExecutor::getMinMarksToLoadStatistics(
            min_marks_per_part,
            std::ranges::count_if(
                parts, [&](const RangesInDataPart & part) { return !part.data_part->areStatisticsCached(columns, statistics_cache.get()); }));
        if (parts.getMarksCountAllParts() < min_marks)
            return nullptr;
    }

    return data.getConditionSelectivityEstimator(parts, required_columns, getContext());
}

ConditionSelectivityEstimatorPtr ReadFromMergeTree::getConditionSelectivityEstimator(const Names & required_columns) const
{
    return getConditionSelectivityEstimator(required_columns, analyzed_result_ptr);
}

ConditionSelectivityEstimatorPtr ReadFromMergeTree::getConditionSelectivityEstimator(
    const Names & required_columns, const AnalysisResultPtr & analyzed_result, bool allow_without_column_statistics) const
{
    if (!canEstimateFromStatistics())
        return nullptr;

    auto get_estimator = [&](const RangesInDataParts & parts_to_estimate)
    {
        ConditionSelectivityEstimatorPtr estimator;
        /// An empty list would load the statistics of every column.
        if (!allow_without_column_statistics || !required_columns.empty())
            estimator = data.getConditionSelectivityEstimator(parts_to_estimate, required_columns, getContext());
        if (!estimator && allow_without_column_statistics)
            estimator = data.getConditionSelectivityEstimatorWithoutColumnStatistics(parts_to_estimate, getContext());
        return estimator;
    };

    const RangesInDataParts & parts = analyzed_result ? analyzed_result->parts_with_ranges : getParts();

    /// Use the execution path's min-max-before-partition order: min-max pruning can
    /// exclude parts on which partition expressions would throw.
    if (!analyzed_result && indexes)
    {
        IndexStats unused_stats;
        auto pruned_parts = MergeTreeDataSelectExecutor::filterPartsByPartition(
            parts, indexes->partition_pruner, indexes->minmax_idx_condition,
            indexes->part_values, getStorageMetadata(), data, getContext(),
            max_block_numbers_to_read.get(), getLogger("ReadFromMergeTree"), unused_stats);
        return get_estimator(pruned_parts);
    }

    return get_estimator(parts);
}

bool ReadFromMergeTree::canRemoveUnusedColumns() const
{
    /// The existing logic is not correct for Graphite, e.g. reading from graphite while having PREWHERE filter on the
    /// time column results in NOT_FOUND_COLUMN_IN_BLOCK
    if (data.merging_params.mode == MergeTreeData::MergingParams::Graphite)
        return false;

    if (query_info.isFinal())
    {
        // Cannot remove columns if FINAL requires them for merging
        NameSet required_for_final
            = getColumnsRequiredForMergingFinal(result_sort_description, storage_snapshot->metadata, data.merging_params);
        const auto has_column_that_is_not_required_for_final
            = std::ranges::any_of(all_column_names, [&](const auto & column_name) { return !required_for_final.contains(column_name); });

        if (!has_column_that_is_not_required_for_final)
            return false;
    }
    return true;
}

ReadFromMergeTree::ColumnPruning ReadFromMergeTree::pruneColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const
{
    ColumnPruning pruning;

    /// Positions in the output header that go away: the unneeded ones, except the ones FINAL merges by.
    SetWithMemoryTracking<size_t> dropped_output_set(unneeded_output_positions.begin(), unneeded_output_positions.end());
    /// Positions in all_column_names that FINAL needs to read whatever else goes away.
    SetWithMemoryTracking<size_t> final_storage_column_positions;
    if (query_info.isFinal())
    {
        const auto required_for_final
            = getColumnsRequiredForMergingFinal(result_sort_description, storage_snapshot->metadata, data.merging_params);

        for (size_t pos = 0; pos < output_header->columns(); ++pos)
        {
            if (required_for_final.contains(output_header->getByPosition(pos).name))
                dropped_output_set.erase(pos);
        }

        /// Merging columns absent from the output header are added by initializePipeline and projected back off there.
        for (size_t pos = 0; pos < all_column_names.size(); ++pos)
        {
            if (required_for_final.contains(all_column_names[pos]) && output_header->has(all_column_names[pos]))
                final_storage_column_positions.insert(pos);
        }
    }

    pruning.dropped_output_positions.assign(dropped_output_set.begin(), dropped_output_set.end());

    /// The storage header has a column per name in `all_column_names`, in their order.
    Block storage_header = storage_snapshot->getSampleBlockForColumns(all_column_names);
    Block row_level_output_header = storage_header;
    if (query_info.row_level_filter)
        row_level_output_header = SourceStepWithFilter::applyPrewhereActions(std::move(row_level_output_header), query_info.row_level_filter, nullptr);

    /// Through PREWHERE: what of its input, the row policy output, nothing needs, and which column of it each output is.
    VectorWithMemoryTracking<std::optional<size_t>> row_level_output_position_of_output;
    if (const auto & prewhere = query_info.prewhere_info)
    {
        pruning.unneeded_row_level_output_positions = FilterStep::getUnneededInputPositions(
            prewhere->prewhere_actions, prewhere->prewhere_column_name, prewhere->remove_prewhere_column, row_level_output_header,
            pruning.dropped_output_positions);
        row_level_output_position_of_output = FilterStep::mapOutputsToInputs(
            prewhere->prewhere_actions, prewhere->prewhere_column_name, prewhere->remove_prewhere_column, row_level_output_header);
    }
    else
    {
        pruning.unneeded_row_level_output_positions = pruning.dropped_output_positions;
        for (size_t pos = 0; pos < row_level_output_header.columns(); ++pos)
            row_level_output_position_of_output.emplace_back(pos);
    }

    /// Through the row policy: what of the storage columns nothing needs, and which storage column each output is.
    VectorWithMemoryTracking<size_t> unneeded_storage_positions;
    VectorWithMemoryTracking<std::optional<size_t>> storage_position_of_row_level_output;
    if (const auto & row_level_filter = query_info.row_level_filter)
    {
        unneeded_storage_positions = FilterStep::getUnneededInputPositions(
            row_level_filter->actions, row_level_filter->column_name, row_level_filter->do_remove_column, storage_header,
            pruning.unneeded_row_level_output_positions);
        storage_position_of_row_level_output = FilterStep::mapOutputsToInputs(
            row_level_filter->actions, row_level_filter->column_name, row_level_filter->do_remove_column, storage_header);
    }
    else
    {
        unneeded_storage_positions = pruning.unneeded_row_level_output_positions;
        for (size_t pos = 0; pos < storage_header.columns(); ++pos)
            storage_position_of_row_level_output.emplace_back(pos);
    }

    for (const auto & row_level_output_position : row_level_output_position_of_output)
        pruning.storage_position_of_output.push_back(
            row_level_output_position ? storage_position_of_row_level_output.at(*row_level_output_position) : std::nullopt);

    SetWithMemoryTracking<size_t> dropped_storage_column_positions(unneeded_storage_positions.begin(), unneeded_storage_positions.end());
    for (size_t pos : final_storage_column_positions)
        dropped_storage_column_positions.erase(pos);
    pruning.dropped_storage_positions.assign(dropped_storage_column_positions.begin(), dropped_storage_column_positions.end());

    return pruning;
}

ReadFromMergeTree::RemoveUnusedColumnsResult ReadFromMergeTree::applyColumnPruning(const ColumnPruning & pruning)
{
    /// The headers the filters were worked out on, before any of them changes.
    const Block storage_header = storage_snapshot->getSampleBlockForColumns(all_column_names);
    Block row_level_output_header = storage_header;
    if (query_info.row_level_filter)
        row_level_output_header = SourceStepWithFilter::applyPrewhereActions(Block(storage_header), query_info.row_level_filter, nullptr);

    bool changes_filters = false;
    if (auto & prewhere = query_info.prewhere_info)
    {
        auto prewhere_pruning = FilterStep::pruneDAGOutputsByPosition(
            prewhere->prewhere_actions, prewhere->prewhere_column_name, prewhere->remove_prewhere_column, row_level_output_header,
            pruning.dropped_output_positions);
        changes_filters |= prewhere_pruning.changed;
        chassert(prewhere_pruning.unneeded_input_positions == pruning.unneeded_row_level_output_positions);
    }

    if (auto & row_level_filter = query_info.row_level_filter)
    {
        auto row_level_pruning = FilterStep::pruneDAGOutputsByPosition(
            row_level_filter->actions, row_level_filter->column_name, row_level_filter->do_remove_column, storage_header,
            pruning.unneeded_row_level_output_positions);
        changes_filters |= row_level_pruning.changed;
    }

    if (!changes_filters && pruning.dropped_storage_positions.empty())
        return {};

    /// Both in order, so they are followed at once.
    Names new_column_names;
    auto next_dropped = pruning.dropped_storage_positions.begin();
    for (size_t pos = 0; pos < all_column_names.size(); ++pos)
    {
        if (next_dropped != pruning.dropped_storage_positions.end() && *next_dropped == pos)
            ++next_dropped;
        else
            new_column_names.push_back(all_column_names[pos]);
    }
    all_column_names = std::move(new_column_names);

    const size_t former_output_column_count = output_header->columns();
    output_header = std::make_shared<const Block>(MergeTreeSelectProcessor::transformHeader(
        storage_snapshot->getSampleBlockForColumns(all_column_names),
        query_info.row_level_filter,
        query_info.prewhere_info));

    if (former_output_column_count - pruning.dropped_output_positions.size() != output_header->columns())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Unexpected number of output columns after removing unused columns from ReadFromMergeTree: "
            "{} columns, {} of them dropped, but {} left",
            former_output_column_count,
            pruning.dropped_output_positions.size(),
            output_header->columns());

    /// Update analysis result if it exists
    if (analyzed_result_ptr)
        analyzed_result_ptr->column_names_to_read = all_column_names;

    required_source_columns = all_column_names;

    RemoveUnusedColumnsResult result;
    result.step_changed = true;
    result.dropped_output_positions = pruning.dropped_output_positions;
    return result;
}

ReadFromMergeTree::RemoveUnusedColumnsResult
ReadFromMergeTree::removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & /*inputs*/)
{
    if (output_header == nullptr)
        return {};

    return applyColumnPruning(pruneColumns(unneeded_output_positions));
}

IQueryPlanStep::ReplacedColumns ReadFromMergeTree::replaceColumnsWithSubcolumns(
    const ColumnsToSubcolumns & needed, const VectorWithMemoryTracking<ReplacedColumns> & /*replaced*/, const SharedHeaders & /*new_input_headers*/)
{
    if (output_header == nullptr || (query_info.isFinal() && !data.supportsSubcolumnOptimizationWithFinal()))
        return {};

    /// a filter of the read reads the whole column
    const auto is_input_of = [](const ActionsDAG & filter, const String & column)
    {
        return std::ranges::contains(filter.getInputs(), column, &ActionsDAG::Node::result_name);
    };

    const auto can_read = [&](const String & column, const NameOrderedSet & subcolumns)
    {
        if (query_info.prewhere_info && is_input_of(query_info.prewhere_info->prewhere_actions, column))
            return false;
        if (query_info.row_level_filter && is_input_of(query_info.row_level_filter->actions, column))
            return false;

        /// a pending mutation or a type change can make a direct subcolumn read differ
        if (!canReadColumnsAhead({column}, getParts()))
            return false;

        const auto & type = output_header->getByName(column).type;
        return std::ranges::all_of(subcolumns, [&](const auto & subcolumn)
        {
            /// the name must really be this column's subcolumn, a sibling column can answer to it too
            /// and prewhere may already read it without returning it
            const auto subcolumn_name = Nested::concatenateName(column, subcolumn);
            return tryGetPathOfSubcolumnOfColumn(storage_snapshot, column, subcolumn_name, type->getSubcolumnType(subcolumn))
                && (!std::ranges::contains(all_column_names, subcolumn_name) || output_header->has(subcolumn_name));
        });
    };

    /// positions of the needed columns by name, and the names of the needed subcolumns
    MapWithMemoryTracking<String, size_t> positions;
    NameSet needed_subcolumns;
    for (const auto & [position, subcolumns] : needed)
    {
        const auto & column = output_header->getByPosition(position).name;
        positions.emplace(column, position);
        for (const auto & subcolumn : subcolumns)
            needed_subcolumns.insert(Nested::concatenateName(column, subcolumn));
    }

    /// read each name once, two columns can ask for the same subcolumn
    NameSet read(std::from_range, all_column_names);
    ReplacedColumns replaced;
    Names column_names;
    for (const auto & column : all_column_names)
    {
        /// a column reused as another one's subcolumn stays whole
        const auto it = positions.find(column);
        if (it == positions.end() || needed_subcolumns.contains(column) || !can_read(column, needed.at(it->second)))
        {
            column_names.push_back(column);
            continue;
        }

        const size_t position = it->second;
        for (const auto & subcolumn : needed.at(position))
        {
            auto subcolumn_name = Nested::concatenateName(column, subcolumn);
            if (read.insert(subcolumn_name).second)
                column_names.push_back(subcolumn_name);
            replaced[position].emplace(subcolumn, std::move(subcolumn_name));
        }
    }

    if (replaced.empty())
        return {};

    all_column_names = std::move(column_names);
    output_header = std::make_shared<const Block>(MergeTreeSelectProcessor::transformHeader(
        storage_snapshot->getSampleBlockForColumns(all_column_names),
        query_info.row_level_filter,
        query_info.prewhere_info));

    if (analyzed_result_ptr)
        analyzed_result_ptr->column_names_to_read = all_column_names;

    required_source_columns = all_column_names;
    return replaced;
}

ReadFromMergeTree::LazilyReadablePositions ReadFromMergeTree::getLazilyReadablePositions(const ColumnPruning & pruning) const
{
    const auto & virtuals = getStorageMetadata()->virtuals;

    VectorWithMemoryTracking<size_t> positions;
    Names column_names;
    for (size_t position = 0; position < pruning.storage_position_of_output.size(); ++position)
    {
        const auto storage_position = pruning.storage_position_of_output[position];
        if (storage_position && !virtuals.has(all_column_names.at(*storage_position)))
        {
            positions.push_back(position);
            column_names.push_back(all_column_names.at(*storage_position));
        }
    }

    /// A lazy read would fill such a column with values of its own, other than the ones the main read has for it and for
    /// the columns it computed from it.
    const auto non_deterministic = getNonDeterministicDefaults(
        column_names, storage_snapshot->metadata->getColumns(), [&](const String & column)
        {
            return isFilledFromDefaultInSomePart(column, getParts(), storage_snapshot->metadata, mutations_snapshot, context);
        }, context);

    LazilyReadablePositions readable;
    for (size_t i = 0; i < positions.size(); ++i)
    {
        if (non_deterministic.contains(column_names[i]))
            continue;

        const auto storage_position = *pruning.storage_position_of_output[positions[i]];
        const bool read_by_main = !std::ranges::binary_search(pruning.dropped_storage_positions, storage_position);

        readable.positions.push_back(positions[i]);
        if (read_by_main)
            readable.read_twice.push_back(positions[i]);
    }
    return readable;
}

ReadFromMergeTree::LazilyReadablePositions ReadFromMergeTree::getLazilyReadablePositions(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const
{
    if (output_header == nullptr)
        return {};

    return getLazilyReadablePositions(pruneColumns(unneeded_output_positions));
}

std::pair<ReadFromMergeTree::RemoveUnusedColumnsResult, std::unique_ptr<LazilyReadFromMergeTree>>
ReadFromMergeTree::removeUnusedColumnsAndCreateLazyReadStep(
    const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<size_t> & lazy_output_positions)
{
    if (output_header == nullptr)
        return {};

    const auto pruning = pruneColumns(unneeded_output_positions);
    if (lazy_output_positions.empty())
        return {applyColumnPruning(pruning), nullptr};

    /// The lazily readable positions and the lazy ones are both in order, so they are followed at once.
    const auto readable = getLazilyReadablePositions(pruning).positions;
    auto next_readable = readable.begin();
    VectorWithMemoryTracking<size_t> lazy_storage_positions;
    for (size_t position : lazy_output_positions)
    {
        while (next_readable != readable.end() && *next_readable < position)
            ++next_readable;
        if (next_readable == readable.end() || *next_readable != position)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Column {} of the read cannot be read lazily", output_header->getByPosition(position).name);
        lazy_storage_positions.push_back(*pruning.storage_position_of_output.at(position));
    }

    /// In the order the read reads them.
    std::ranges::sort(lazy_storage_positions);
    Names columns_to_read_lazily;
    for (size_t storage_position : lazy_storage_positions)
        columns_to_read_lazily.push_back(all_column_names.at(storage_position));

    auto lazy_reading_header = std::make_shared<const Block>(
        MergeTreeSelectProcessor::transformHeader(storage_snapshot->getSampleBlockForColumns(columns_to_read_lazily), nullptr, nullptr));

    PartRangesReadInfo info(getParts(), context->getSettingsRef(), *data.getSettings());
    auto lazy_reading = std::make_unique<LazilyReadFromMergeTree>(
        std::move(lazy_reading_header),
        block_size.max_block_size_rows,
        info.min_marks_for_concurrent_read,
        reader_settings,
        mutations_snapshot,
        storage_snapshot,
        context,
        data.getLogName());

    auto result = applyColumnPruning(pruning);

    lazy_read_rows = std::make_shared<LazyMaterializingRows>();
    lazy_reading->setLazyMaterializingRows(lazy_read_rows);
    columns_read_lazily = std::move(columns_to_read_lazily);

    return {std::move(result), std::move(lazy_reading)};
}

void ReadFromMergeTree::shareLazyReadOf(const ReadFromMergeTree & other)
{
    lazy_read_rows = other.lazy_read_rows;
    columns_read_lazily = other.columns_read_lazily;
}

void ReadFromMergeTree::setDistributedRead(size_t bucket_count)
{
    distributed_read_bucket_count = bucket_count;
}

/// A process-wide counter gives each bucketed read a distinct task-parameter key. Assigned on the
/// coordinator and serialized, so the worker reads under the same key.
static String nextDistributedReadParamName()
{
    static std::atomic<UInt64> counter{0};
    return "read_bucket_" + toString(counter.fetch_add(1, std::memory_order_relaxed));
}

size_t ReadFromMergeTree::setupDistributedReadBuckets(size_t target_buckets, size_t max_total_buckets)
{
    /// A bucketed read is pinned to the coordinator's marks and cannot reproduce these features on the
    /// worker, so fall back to a serial read instead of bucketing and then failing when the fragment ships.
    if (!supportsBucketedRead())
    {
        LOG_TRACE(log, "Distributed read not bucketed: the read does not support bucketing");
        return 0;
    }

    /// The buckets of FINAL are ranges of the primary key, and the parts with a previous sorting key
    /// cannot be compared with the others by their primary index. Only the parts that the query reads count.
    if (isQueryWithFinal() && hasPartsToReadWithPreviousSortingKey())
    {
        LOG_TRACE(log, "Distributed read not bucketed: some parts have a previous sorting key");
        return 0;
    }

    /// A non-FINAL read needs no merge, so its marks can be split arbitrarily: cut the analyzed marks into
    /// contiguous mark-balanced slices, one bucket each. FINAL needs primary-key-range layers (handled
    /// below) so a deduplication group stays within one bucket.
    if (!isQueryWithFinal() || data.merging_params.mode == MergeTreeData::MergingParams::Ordinary)
    {
        auto analysis = getOrCreateAnalyzedResult();
        if (!analysis || analysis->parts_with_ranges.empty())
        {
            LOG_TRACE(log, "Distributed read not bucketed: nothing to read");
            return 0;
        }

        /// Keep every bucket, including empty ones, so the count stays `target_buckets` and matches the
        /// downstream exchange (dropping empties would shrink the count for tiny tables and force a reshuffle).
        VectorWithMemoryTracking<DistributedReadBucket> buckets;
        for (auto & slice : sliceMarksAcrossBuckets(analysis->parts_with_ranges, target_buckets))
            buckets.push_back({std::move(slice), /*needs_merge=*/ false, {}, 0});

        if (buckets.empty() || buckets.size() > max_total_buckets)
            return 0;

        distributed_read_lanes_per_task = 1;
        setDistributedRead(buckets.size());
        distributed_read_param_name = nextDistributedReadParamName();
        distributed_read_buckets = std::move(buckets);
        return distributed_read_buckets.size();
    }

    /// FINAL: split into primary-key-range layers, each merged independently.
    /// SAMPLE interacts with layer boundaries in undefined ways, and splitting needs a safe, uniformly
    /// ordered primary key. Read serially otherwise.
    const auto & modifiers = query_info.table_expression_modifiers;
    if (modifiers && (modifiers->hasSampleSizeRatio() || modifiers->hasSampleOffsetRatio()))
    {
        LOG_TRACE(log, "Distributed FINAL read not bucketed: SAMPLE");
        return 0;
    }

    /// `Graphite` rollup parameters are not shipped to the worker, so its FINAL cannot be range-split. Read serially.
    if (data.merging_params.mode == MergeTreeData::MergingParams::Graphite)
    {
        LOG_TRACE(log, "Distributed FINAL read not bucketed: Graphite rollup");
        return 0;
    }

    const auto & primary_key = storage_snapshot->metadata->getPrimaryKey();
    if (!isSafePrimaryKey(primary_key))
    {
        LOG_TRACE(log, "Distributed FINAL read not bucketed: the primary key is not safe for range splitting");
        return 0;
    }

    auto in_reverse_order = deriveReverseOrder(primary_key, storage_snapshot->metadata->getSortingKey());
    if (!in_reverse_order)
    {
        LOG_TRACE(log, "Distributed FINAL read not bucketed: mixed sort directions");
        return 0;
    }

    auto analysis = getOrCreateAnalyzedResult();
    if (!analysis || analysis->parts_with_ranges.empty())
    {
        LOG_TRACE(log, "Distributed read not bucketed: nothing to read");
        return 0;
    }

    /// When FINAL does not merge across partitions, a layer must not span partitions (a key may
    /// repeat across partitions and must stay unmerged): make one span per partition. Otherwise
    /// all parts form a single span.
    VectorWithMemoryTracking<RangesInDataParts> spans;
    if (doNotMergePartsAcrossPartitionsFinal())
    {
        auto part_it = analysis->parts_with_ranges.begin();
        while (part_it != analysis->parts_with_ranges.end())
        {
            const auto partition_id = part_it->data_part->info.getPartitionId();
            RangesInDataParts span;
            while (part_it != analysis->parts_with_ranges.end() && part_it->data_part->info.getPartitionId() == partition_id)
            {
                span.push_back(*part_it);
                ++part_it;
            }
            spans.push_back(std::move(span));
        }
    }
    else
    {
        /// Copy (not move): the analysis result is cached and reused by later callers (serialize, pipeline).
        spans.push_back(analysis->parts_with_ranges);
    }

    size_t total_marks = 0;
    for (const auto & span : spans)
        total_marks += span.getMarksCountAllParts();

    /// Target number of merge layers per task, fixed so the split does not depend on the
    /// machine that builds the plan.
    constexpr size_t target_lanes_per_task = 16;
    const size_t layer_budget = target_buckets * target_lanes_per_task;

    /// Split each span by primary key into non-intersecting ranges (owned by a single level>0 part,
    /// already deduplicated, read without a merge) and intersecting ranges (merged in PK-range layers),
    /// each getting a share of the span's budget proportional to its marks.
    /// `split_parts_ranges_into_intersecting_and_non_intersecting_final` (default on) gates the split.
    const bool split_non_intersecting
        = context->getSettingsRef()[Setting::split_parts_ranges_into_intersecting_and_non_intersecting_final];
    VectorWithMemoryTracking<DistributedReadBucket> buckets;
    for (auto & span : spans)
    {
        const size_t span_marks = span.getMarksCountAllParts();
        const size_t span_budget = total_marks == 0 ? 1 : std::max<size_t>(1, layer_budget * span_marks / total_marks);

        RangesInDataParts intersecting;
        if (split_non_intersecting)
        {
            auto ranges = splitPartsRanges(std::move(span), *in_reverse_order, log);
            intersecting = std::move(ranges.intersecting_parts_ranges);

            /// Non-intersecting ranges read without a merge (the worker applies the engine sign/is_deleted
            /// filter); slice them by marks like a plain read.
            const size_t non_intersecting_marks = ranges.non_intersecting_parts_ranges.getMarksCountAllParts();
            if (non_intersecting_marks > 0)
            {
                const size_t non_intersecting_buckets = std::max<size_t>(1, span_budget * non_intersecting_marks / span_marks);
                for (auto & slice : sliceMarksAcrossBuckets(ranges.non_intersecting_parts_ranges, non_intersecting_buckets))
                    if (!slice.empty())
                        buckets.push_back({std::move(slice), /*needs_merge=*/ false, {}, 0});
            }
        }
        else
        {
            intersecting = std::move(span);
        }

        /// Intersecting ranges become PK-range layers; each keeps its span's borders and its index among
        /// them so the worker can rebuild the trimming filter for its interval, then merge-dedup.
        const size_t intersecting_marks = intersecting.getMarksCountAllParts();
        if (intersecting_marks > 0)
        {
            const size_t intersecting_layers = std::max<size_t>(1, span_budget * intersecting_marks / span_marks);
            auto split = splitIntersectingPartsRangesIntoLayers(
                std::move(intersecting), intersecting_layers, primary_key.column_names.size(), *in_reverse_order, log);
            for (size_t i = 0; i < split.layers.size(); ++i)
                if (!split.layers[i].empty())
                    buckets.push_back({split.layers[i].getDescriptions(), /*needs_merge=*/ true, split.borders, i});
        }
    }

    /// Group the layers into `target_buckets` tasks. More layers than the target (a per-partition
    /// split makes at least one per partition) just mean more lanes per task, and each task ships
    /// only its own lanes. A single task or a task count above the ceiling reads serially.
    const size_t lanes_per_task = std::max<size_t>(1, (buckets.size() + target_buckets - 1) / target_buckets);
    const size_t tasks = (buckets.size() + lanes_per_task - 1) / lanes_per_task;
    if (tasks <= 1 || tasks > max_total_buckets)
    {
        LOG_TRACE(log, "Distributed FINAL read not bucketed: {} layers in {} lanes per task make {} tasks (target {}, limit {})",
            buckets.size(), lanes_per_task, tasks, target_buckets, max_total_buckets);
        return 0;
    }

    LOG_TRACE(log, "Distributed FINAL read bucketed: {} layers in {} lanes per task make {} tasks (target {})",
        buckets.size(), lanes_per_task, tasks, target_buckets);
    distributed_read_lanes_per_task = lanes_per_task;
    distributed_read_buckets = std::move(buckets);
    setDistributedRead(tasks);
    distributed_read_param_name = nextDistributedReadParamName();
    return tasks;
}

VectorWithMemoryTracking<String> ReadFromMergeTree::serializeDistributedReadBuckets(const DistributedExecutionFormatsVersion & formats) const
{
    VectorWithMemoryTracking<String> result;
    if (distributed_read_buckets.empty())
        return result;

    const auto & primary_key = storage_snapshot->metadata->getPrimaryKey();
    DB::FormatSettings format_settings;

    /// Each task gets `distributed_read_lanes_per_task` consecutive virtual buckets (lanes): a count, then
    /// for each lane its marks, its merge flag, and (for a merge lane) the span borders + its index among
    /// them so the worker can rebuild the trimming filter. Borders are concrete PK values (the producer
    /// gates on `isSafePrimaryKey`).
    const size_t lanes_per_task = std::max<size_t>(1, distributed_read_lanes_per_task);
    for (size_t start = 0; start < distributed_read_buckets.size(); start += lanes_per_task)
    {
        const size_t end = std::min(start + lanes_per_task, distributed_read_buckets.size());
        WriteBufferFromOwnString buf;
        writeVarUInt(end - start, buf);
        for (size_t i = start; i < end; ++i)
        {
            const auto & bucket = distributed_read_buckets[i];
            bucket.marks.serialize(buf, formats.readBucketMarksVersion(), formats.mergeTreePartInfoVersion());
            writeBinary(bucket.needs_merge, buf);
            if (bucket.needs_merge)
            {
                const size_t border_arity = bucket.borders.empty() ? 0 : bucket.borders.front().size();
                writeVarUInt(border_arity, buf);
                writeVarUInt(bucket.borders.size(), buf);
                for (const auto & border : bucket.borders)
                    for (size_t j = 0; j < border_arity; ++j)
                        primary_key.data_types[j]->getDefaultSerialization()->serializeBinary(border[j], buf, format_settings);
                writeVarUInt(bucket.index, buf);
            }
        }
        result.push_back(buf.str());
    }
    return result;
}

Strings ReadFromMergeTree::getShardsForDistributedRead() const
{
    Strings default_shard_list = {"0"};

    if (distributed_read_bucket_count == 0)
        return default_shard_list;

    auto analysis_result = getOrCreateAnalyzedResult();
    if (!analysis_result)
        return default_shard_list;

    /// TODO: take into account selected ranges?

    Strings list_of_shards;
    for (size_t i = 0; i < distributed_read_bucket_count; ++i)
        list_of_shards.push_back(std::to_string(i));

    return list_of_shards;
}


bool ReadFromMergeTree::supportsBucketedRead() const
{
    bool unsupported_deferred_filters = deferred_row_level_filter || deferred_prewhere_info;
#if CLICKHOUSE_CLOUD
    /// Deferred FINAL filters are reapplied after the merge only by the shared-storage stateless-worker
    /// read, which ships them explicitly. The replica path and the non-shared full-replica fallback would
    /// apply them before FINAL, so a deferred-FINAL read can be bucketed only on the shared-storage worker.
    if (data.isSharedStorage()
        && !context->getSettingsRef()[Setting::distributed_plan_prefer_replicas_over_workers])
        unsupported_deferred_filters = false;
#endif
    /// An order set before the plan was optimized is rejected in getReasonReadCannotBeDistributed,
    /// so it cannot reach here. Do not gate on it: the worker
    /// path asks for its order before consulting this, and refusing would route the read to a node with no catalog.
    return !unsupported_deferred_filters
        && !(analyzed_result_ptr && analyzed_result_ptr->readFromProjection())
        && index_read_tasks.empty();
}


void ReadFromMergeTree::verifyBucketedReadSupported() const
{
    /// A bucketed read is pinned to the coordinator's part list and cannot re-derive a projection or
    /// text index tasks. A non-bucket read reaches a node that re-plans it locally and re-derives them
    /// (a full replica; reads the stateless worker cannot reproduce are routed to a replica too).
    /// ReadInOrder is now supported, it's info is serialized and sent to the replicas. Deferred
    /// FINAL filters are gated in supportsBucketedRead (bucketed only for the worker path) and rejected
    /// in serialize.
    if (distributed_read_bucket_count == 0)
        return;

    if (analyzed_result_ptr && analyzed_result_ptr->readFromProjection())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "make_distributed_plan does not support a distributed read from a projection");
    if (!index_read_tasks.empty())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "make_distributed_plan does not support a distributed read using direct text index tasks");
}


void ReadFromMergeTree::serialize(Serialization & ctx) const
{
    /// TODO(unique-key): support distributed plans.
    if (getStorageMetadata()->hasUniqueKey())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "distributed query plan is not supported on UNIQUE KEY tables");

    /// A read selected for Top-K filtering (`top_k_filter_info`) is serialized as a plain read: the selection
    /// and its `TopKThresholdTracker` are local to this server. Plan-based parallel replicas ship such a read
    /// before `installTopKDynamicFilter` adds `__topKFilter` to its PREWHERE, and a replica optimizes the
    /// fragment it receives again, so it selects the read for Top-K itself, with its own tracker, when the
    /// fragment has the sorting step with the limit. `make_distributed_plan` selects a read only for the skip
    /// index, which narrowed its marks before they were split, and each worker selects the read again.

    verifyBucketedReadSupported();
    /// The replica path serializes deferred FINAL filters as ordinary read filters, which would apply them
    /// before FINAL. The coordinator only buckets a deferred-FINAL read for the stateless worker, so a
    /// bucketed deferred read must never reach this replica serializer -- reject it rather than return
    /// rows filtered before the merge.
    if (distributed_read_bucket_count > 0 && (deferred_row_level_filter || deferred_prewhere_info))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "make_distributed_plan does not support a bucketed distributed read with deferred FINAL filters on the replica path");

    StorageID table_id = data.getStorageID();
    writeStringBinary(table_id.getDatabaseName(), ctx.out);
    writeStringBinary(table_id.getTableName(), ctx.out);
    writeVarUInt(getAllColumnNames().size(), ctx.out);
    for (const auto & column : getAllColumnNames())
        writeStringBinary(column, ctx.out);

    /// TODO: not sure that these fields should be serialized, maybe they should be recalculated at target
    writeVarUInt(getMaxBlockSize(), ctx.out);
    writeVarUInt(getNumStreams(), ctx.out);

    const auto & table_expression_modifiers = query_info.table_expression_modifiers;

    UInt8 flags = 0;
    /// A table without modifiers can be read with the query-level FINAL.
    if (query_info.isFinal())
        flags |= 1;
    if (table_expression_modifiers && table_expression_modifiers->hasSampleSizeRatio())
        flags |= 2;
    if (table_expression_modifiers && table_expression_modifiers->hasSampleOffsetRatio())
        flags |= 4;
    if (query_info.row_level_filter != nullptr)
        flags |= 8;
    if (query_info.prewhere_info != nullptr)
        flags |= 16;
    /// Parallel replicas reading: the replica rebuilds the read in parallel-reading mode and resolves the
    /// coordinator callbacks + its replica number from its own context, so neither is serialized here.
    if (is_parallel_reading_from_replicas)
        flags |= 32;
    /// The optimizer may have turned the query-condition cache off for correctness rather than
    /// performance (e.g. lazy FINAL or vector-search reads call `disableQueryConditionCache`), so the
    /// worker's rebuilt read must not silently re-enable it. Carried as a bare flag bit with no extra payload.
    /// (`allow_top_k_prewhere_query_condition_cache` needs no bit: it only matters together with
    /// `top_k_filter_info`, and a TopK-stamped read is rejected above.)
    if (!allow_query_condition_cache)
        flags |= 64;

    writeIntBinary(flags, ctx.out);
    if (table_expression_modifiers && table_expression_modifiers->hasSampleSizeRatio())
        serializeRational(*table_expression_modifiers->getSampleSizeRatio(), ctx.out);

    if (table_expression_modifiers && table_expression_modifiers->hasSampleOffsetRatio())
        serializeRational(*table_expression_modifiers->getSampleOffsetRatio(), ctx.out);

    if (query_info.row_level_filter)
        query_info.row_level_filter->serialize(ctx);

    if (query_info.prewhere_info)
        query_info.prewhere_info->serialize(ctx);

    /// `join_runtime_filters_for_index_analysis` (the descriptors that drive left-side granule pruning
    /// for `enable_join_runtime_filters_index_analysis`) is not serialized, and does not need to be: the
    /// worker rebuilds a fresh `ReadFromMergeTree` in `deserialize` and then optimizes the plan it
    /// received, which attaches its own descriptors. A read that ends up without them reads its share
    /// unpruned - correct, just unoptimized - which is what still happens with `make_distributed_plan`.
    /// `05153_join_runtime_filters_index_analysis_modes` pins which modes prune.

    /// Every distributed bucket's marks travel in its own per-read task parameter (set during fan-out),
    /// so the shared step carries only the bucket count and this read's parameter key.
    writeVarUInt(distributed_read_bucket_count, ctx.out);

    const bool ship_input_order_info = query_info.input_order_info != nullptr && distributed_read_bucket_count > 0;

    /// The first columns of the sorting key of the table, with their directions.
    auto write_sorting_key_columns = [&](size_t count)
    {
        const auto & sorting_key = getStorageMetadata()->getSortingKey();
        count = std::min(count, sorting_key.column_names.size());

        writeVarUInt(count, ctx.out);
        for (size_t i = 0; i < count; ++i)
        {
            String column_name = sorting_key.column_names[i];
            /// A test pretends that the table of the coordinator has another sorting key.
            fiu_do_on(FailPoints::distributed_plan_read_in_order_with_another_sorting_key,
            {
                column_name += "_of_another_sorting_key";
            });

            writeStringBinary(column_name, ctx.out);
            writeBinary(static_cast<UInt8>(!sorting_key.reverse_flags.empty() && sorting_key.reverse_flags[i]), ctx.out);
        }
    };

    writeVarUInt(ship_input_order_info ? 1 : 0, ctx.out);
    if (ship_input_order_info)
    {
        writeVarUInt(query_info.input_order_info->used_prefix_of_sorting_key_size, ctx.out);
        writeIntBinary(static_cast<Int8>(query_info.input_order_info->direction), ctx.out);
        writeVarUInt(query_info.input_order_info->limit, ctx.out);

        /// The receiver applies the length of the prefix to the sorting key that its table has. The key can be
        /// changed by ALTER, and the servers apply the change one after another, so the prefix itself is sent as
        /// well: the receiver refuses the plan if it is not a prefix of its own sorting key (see `deserialize`).
        if (ctx.step_version >= STEP_VERSION_WITH_SORTING_KEY)
            write_sorting_key_columns(query_info.input_order_info->used_prefix_of_sorting_key_size);
    }

    /// A server of an older version cannot get the keys (the step is serialized with a version below 3 for it),
    /// and it applies the plan to the keys that its own table has. An older version does not change the keys the way
    /// that leaves previous keys, so if the table has them here, that server has other keys: the plan is not sent.
    if (ctx.step_version < STEP_VERSION_WITH_SORTING_KEY && getStorageMetadata()->hasPreviousSortingKeys()
        && (ship_input_order_info || (distributed_read_bucket_count > 0 && isQueryWithFinal())))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "make_distributed_plan: a distributed read in the order of the sorting key, or with FINAL, of a table whose keys "
            "were changed by ALTER requires query plan serialization version >= {}; all nodes must run the same version",
            DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_READ_IN_ORDER_SORTING_KEY);

    /// The buckets of a read with FINAL are ranges of the primary key, and the receiver merges the rows of a bucket by
    /// the sorting key that its table has. The keys can be changed by ALTER, and the servers apply the change one after
    /// another, so the keys are sent with such a read: the receiver refuses the plan if its table has other keys.
    if (ctx.step_version >= STEP_VERSION_WITH_SORTING_KEY)
    {
        const bool ship_keys = distributed_read_bucket_count > 0 && isQueryWithFinal();
        writeVarUInt(ship_keys ? 1 : 0, ctx.out);
        if (ship_keys)
        {
            write_sorting_key_columns(std::numeric_limits<size_t>::max());
            writeVarUInt(getStorageMetadata()->getPrimaryKey().column_names.size(), ctx.out);
        }
    }

    if (distributed_read_bucket_count > 0)
        writeStringBinary(distributed_read_param_name, ctx.out);

    if (ctx.step_version >= STEP_VERSION_WITH_READ_SUFFIX)
        writeStringBinary(query_info.parallel_replicas_read_suffix, ctx.out);
    else if (!query_info.parallel_replicas_read_suffix.empty())
        /// A parallel replicas plan is written with the newest version, and a replica that can't read it is excluded.
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A parallel replicas read with the suffix '{}' is written with step version {}",
            query_info.parallel_replicas_read_suffix, ctx.step_version);
}

/// Checks that the inputs of filter actions (`PREWHERE`, row policy) have the same types as the table columns.
/// The output header check does not cover columns used only in filters.
void checkFilterInputsMatchTable(
    const ActionsDAG & actions, const StorageSnapshot & storage_snapshot, const StorageID & table_id)
{
    /// Look up the columns as the reader does, so the types are those the filters will get.
    const auto options = getReadTaskColumnsOptions(/*with_subcolumns=*/ true);

    for (const auto * input : actions.getInputs())
    {
        /// Inputs that are not table columns are skipped, e.g. the row policy filter result used by `PREWHERE`.
        auto column = storage_snapshot.tryGetColumn(options, input->result_name);
        if (column && !column->type->equals(*input->result_type))
            throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS,
                "The structure of table {} changed after the query plan was built. The plan filters by column {} of type {}, "
                "the table has it of type {}",
                table_id.getNameForLogs(), input->result_name, input->result_type->getName(), column->type->getName());
    }
}

std::unique_ptr<IQueryPlanStep> ReadFromMergeTree::deserialize(Deserialization & ctx)
{
    String database_name;
    String table_name;
    readStringBinary(database_name, ctx.in);
    readStringBinary(table_name, ctx.in);

    size_t num_columns = 0;
    readVarUInt(num_columns, ctx.in);
    Names column_names;
    for (size_t i = 0; i < num_columns; ++i)
    {
        String column_name;
        readStringBinary(column_name, ctx.in);
        column_names.push_back(column_name);
    }

    UInt64 max_block_size = 0;
    readVarUInt(max_block_size, ctx.in);
    size_t num_streams = 0;
    readVarUInt(num_streams, ctx.in);

    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);

    const bool has_final = flags & 1;
    const bool has_sample_size_ratio = flags & 2;
    const bool has_sample_offset_ratio = flags & 4;
    const bool has_row_level_filter = flags & 8;
    const bool has_prewhere_info = flags & 16;
    const bool enable_parallel_reading = flags & 32;
    const bool query_condition_cache_disabled = flags & 64;

    std::optional<TableExpressionModifiers::Rational> sample_size_ratio;
    std::optional<TableExpressionModifiers::Rational> sample_offset_ratio;
    if (has_sample_size_ratio)
        sample_size_ratio = deserializeRational(ctx.in);
    if (has_sample_offset_ratio)
        sample_offset_ratio = deserializeRational(ctx.in);

    SelectQueryInfo query_info;
    query_info.table_expression_modifiers.emplace(has_final, sample_size_ratio, sample_offset_ratio);

    /// The limits are not serialized, and `ISource` falls back to an empty list, so without this the byte
    /// limits and the read-speed and timeout checks would not be enforced for a read in a shipped plan
    /// fragment (plan-based parallel replicas and `make_distributed_plan`). Derive them from the settings
    /// that arrived with the query, the same way `resolveStorages` does for `ReadFromTableStep`. This is done
    /// at deserialization rather than on the built pipeline, so it covers every execution path of a shipped
    /// plan, and a subquery read that index analysis in `readFromParts` builds a set from is limited too.
    /// The stage is not the initiator's, which keeps the minimal-speed limits to it.
    auto storage_limits = std::make_shared<StorageLimitsList>();
    storage_limits->emplace_back(buildStorageLimits(*ctx.context, SelectQueryOptions(QueryProcessingStage::FetchColumns)));
    query_info.storage_limits = std::move(storage_limits);

    if (has_row_level_filter)
        query_info.row_level_filter = std::make_shared<FilterDAGInfo>(FilterDAGInfo::deserialize(ctx));
    if (has_prewhere_info)
        query_info.prewhere_info = std::make_shared<PrewhereInfo>(PrewhereInfo::deserialize(ctx));

    /// The per-bucket marks travel in a per-read task parameter, so the step carries only the count and
    /// this read's parameter key.
    size_t distributed_read_bucket_count = 0;
    readVarUInt(distributed_read_bucket_count, ctx.in);

    size_t input_order_prefix_size = 0;
    Int8 input_order_direction = 1;
    UInt64 input_order_limit = 0;
    bool has_input_order_info = false;
    /// The expressions of the sorting key that the coordinator reads in the order of, and whether each of them is in reverse order.
    /// A peer below `DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_READ_IN_ORDER_SORTING_KEY` does not send them.
    using SortingKeyColumns = VectorWithMemoryTracking<std::pair<String, bool>>;
    std::optional<SortingKeyColumns> input_order_sorting_key_prefix;

    auto read_sorting_key_columns = [&]()
    {
        size_t count = 0;
        readVarUInt(count, ctx.in);

        /// Not reserved: the size comes from the network.
        SortingKeyColumns columns;
        for (size_t i = 0; i < count; ++i)
        {
            String column_name;
            UInt8 is_reverse = 0;
            readStringBinary(column_name, ctx.in);
            readBinary(is_reverse, ctx.in);
            columns.emplace_back(std::move(column_name), is_reverse != 0);
        }
        return columns;
    };
    readVarUInt(has_input_order_info, ctx.in);
    if (has_input_order_info)
    {
        readVarUInt(input_order_prefix_size, ctx.in);
        readIntBinary(input_order_direction, ctx.in);
        readVarUInt(input_order_limit, ctx.in);

        if (ctx.step_version >= STEP_VERSION_WITH_SORTING_KEY)
            input_order_sorting_key_prefix = read_sorting_key_columns();
    }

    /// The keys that the coordinator has built the buckets of a read with FINAL for: the sorting key and the number
    /// of its first columns that are the primary key.
    std::optional<SortingKeyColumns> sorting_key_of_final;
    size_t primary_key_size_of_final = 0;
    if (ctx.step_version >= STEP_VERSION_WITH_SORTING_KEY)
    {
        bool has_keys_of_final = false;
        readVarUInt(has_keys_of_final, ctx.in);
        if (has_keys_of_final)
        {
            sorting_key_of_final = read_sorting_key_columns();
            readVarUInt(primary_key_size_of_final, ctx.in);
        }
    }
    String distributed_read_param_name;
    if (distributed_read_bucket_count > 0)
        readStringBinary(distributed_read_param_name, ctx.in);

    if (ctx.step_version >= STEP_VERSION_WITH_READ_SUFFIX)
        readStringBinary(query_info.parallel_replicas_read_suffix, ctx.in);

    /// The plan is only being drained off the buffer (TCPHandler::skipData) and will be discarded.
    /// All serialized fields have been consumed above, so return a lightweight placeholder that
    /// carries the serialized header (satisfies the header check) instead of doing a table lookup,
    /// index analysis and parallel-replicas callback wiring for a step that is never executed.
    if (ctx.skipping)
        return ReadNothingStep::create(ctx.output_header);

    /// The table could be dropped concurrently after the plan was serialized,
    /// so a failed lookup is a regular error, not a logical one.
    StorageID table_id(database_name, table_name);
    auto storage_ptr = DatabaseCatalog::instance().getTable(table_id, ctx.context);

    auto * merge_tree = castStorage<MergeTreeData>(storage_ptr, DeferredTable::Load).get();
    if (!merge_tree)
        throw Exception(ErrorCodes::UNKNOWN_TABLE,
            "Table {} is not a MergeTree table", table_id.getNameForLogs());

    /// A shipped plan is executed without the planner, which is what records the access info of a
    /// locally planned read (`PlannerJoinTree.cpp`), so without this the worker's `system.query_log`
    /// row names nothing it read. Only the receiver deserializes, so the initiator does not count its
    /// own read twice. The columns are the read step's own: a plan states its access there, and that
    /// can legitimately differ from the initiator's, as after `replaceVectorColumnWithDistanceColumn`.
    if (ctx.context->hasQueryContext())
        ctx.context->getQueryContext()->addQueryAccessInfo(storage_ptr->getStorageID(), column_names);

    MergeTreeData & table = *merge_tree;
    MergeTreeDataSelectExecutor executor(table);

    const auto metadata_snapshot = table.getInMemoryMetadataPtr(ctx.context, false);
    StorageSnapshotPtr storage_snapshot = table.getStorageSnapshot(metadata_snapshot, ctx.context);
    const auto & snapshot_data = assert_cast<const MergeTreeData::SnapshotData &>(*storage_snapshot->data);

    /// A column can be dropped or renamed after the plan was built. `getSampleBlockForColumns` would throw
    /// `NOT_FOUND_COLUMN_IN_BLOCK` for it below.
    for (const auto & column_name : column_names)
    {
        if (!storage_snapshot->tryGetSampleColumn(column_name))
            throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS,
                "The structure of table {} changed after the query plan was built. The plan reads column {}, which the table does not have",
                table_id.getNameForLogs(), backQuote(column_name));
    }

    if (query_info.row_level_filter)
        checkFilterInputsMatchTable(query_info.row_level_filter->actions, *storage_snapshot, table_id);
    if (query_info.prewhere_info)
        checkFilterInputsMatchTable(query_info.prewhere_info->prewhere_actions, *storage_snapshot, table_id);

    RangesInDataPartsPtr parts_for_read = snapshot_data.parts;
    /// Test hook: pretend this replica's snapshot lost its parts after the coordinator planned the read.
    fiu_do_on(FailPoints::distributed_plan_read_empty_snapshot_on_deserialize,
    {
        parts_for_read = std::make_shared<const RangesInDataParts>();
    });

    auto step = executor.readFromParts(
        parts_for_read,
        snapshot_data.mutations_snapshot,
        column_names,
        storage_snapshot,
        query_info,
        ctx.context,
        max_block_size,
        num_streams,
        /*max_block_numbers_to_read*/ nullptr,
        /*merge_tree_select_result_ptr*/ nullptr,
        /// On a replica this rebuilds the read in parallel-reading mode. Passing no extension makes
        /// `readFromParts` take the coordinator callbacks from ctx.context (set by TCPHandler) and the
        /// replica number from client_info. This path is only reached for a plan that will actually be
        /// executed (see the ctx.skipping short-circuit above), so the callbacks are always present.
        enable_parallel_reading,
        /*extension*/ nullptr,
        /*build_empty_step_for_distributed_read*/ distributed_read_bucket_count > 0);

    /// `readFromParts` builds no step when the local snapshot has no parts. `MergeTreeDataSelectExecutor::read`
    /// turns that into an empty plan, so rebuild it as an empty read here too: the caller dereferences the step,
    /// and the `allow_query_condition_cache` bit only matters for a read that exists. A bucketed read always
    /// gets a step, so `initializePipeline` checks its buckets against this replica's empty snapshot.
    if (!step && !distributed_read_bucket_count)
        return ReadNothingStep::create(ctx.output_header);

    if (distributed_read_bucket_count || query_condition_cache_disabled)
    {
        auto * read_from_merge_tree_step = dynamic_cast<ReadFromMergeTree *>(step.get());
        if (!read_from_merge_tree_step)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "ReadFromMergeTree step is expected to be created by readFromParts");
        if (distributed_read_bucket_count)
        {
            read_from_merge_tree_step->setDistributedRead(distributed_read_bucket_count);

            /// Inject the "read in order" the coordinator chose. This replica's ReadFromMergeTree step
            /// drives the ordinary in-order path, including the per-layer merge and the reverse transform.
            /// Only a bucketed read carries the contract: findReadingStep installs the order only when the
            /// exchange pair collapses, which means the read was made distributed.
            /// The length of the prefix is applied to the sorting key that the table has on this server. If the coordinator
            /// has built the plan for another sorting key (it was changed by ALTER, and this server or the coordinator has
            /// not applied the change yet), the rows would be given in another order than the plan expects.
            const auto & sorting_key = read_from_merge_tree_step->getStorageMetadata()->getSortingKey();

            /// A coordinator of an older version does not tell the keys that it has built the plan for (the step has
            /// a version below 3), and it does not change the keys the way that leaves previous keys. So if the table
            /// has them on this server, the plan is built for other keys, and nothing here can check it.
            if (ctx.step_version < STEP_VERSION_WITH_SORTING_KEY && (has_input_order_info || read_from_merge_tree_step->isQueryWithFinal())
                && read_from_merge_tree_step->getStorageMetadata()->hasPreviousSortingKeys())
                throw Exception(ErrorCodes::METADATA_MISMATCH,
                    "The query plan reads table {} in the order of its sorting key or with FINAL, and it comes from a server "
                    "of an older version, which does not tell the keys that the plan is built for, while the keys of the table "
                    "were changed by ALTER on this server. All servers have to run the same version",
                    table_id.getNameForLogs());

            auto is_prefix_of_sorting_key = [&](const SortingKeyColumns & columns)
            {
                if (columns.size() > sorting_key.column_names.size())
                    return false;

                for (size_t i = 0; i < columns.size(); ++i)
                {
                    const auto & [column_name, is_reverse] = columns[i];
                    if (column_name != sorting_key.column_names[i]
                        || is_reverse != (!sorting_key.reverse_flags.empty() && sorting_key.reverse_flags[i]))
                        return false;
                }
                return true;
            };

            auto describe = [](const SortingKeyColumns & columns)
            {
                Names names;
                for (const auto & [column_name, is_reverse] : columns)
                    names.push_back(is_reverse ? column_name + " DESC" : column_name);
                return fmt::format("{}", fmt::join(names, ", "));
            };

            if (has_input_order_info && input_order_sorting_key_prefix && !is_prefix_of_sorting_key(*input_order_sorting_key_prefix))
                throw Exception(ErrorCodes::METADATA_MISMATCH,
                    "The query plan reads table {} in the order of ({}), which is not a prefix of the sorting key ({}) "
                    "that the table has on this server. The sorting key was changed by ALTER, "
                    "and not all servers have applied the change yet. Try again later",
                    table_id.getNameForLogs(), describe(*input_order_sorting_key_prefix), fmt::join(sorting_key.column_names, ", "));

            /// The buckets of a read with FINAL are ranges of the primary key that the coordinator has, and the rows
            /// of a bucket are merged here by the sorting key of this server: both have to be the keys of the coordinator.
            if (sorting_key_of_final)
            {
                const size_t primary_key_size = read_from_merge_tree_step->getStorageMetadata()->getPrimaryKey().column_names.size();
                if (sorting_key_of_final->size() != sorting_key.column_names.size()
                    || !is_prefix_of_sorting_key(*sorting_key_of_final)
                    || primary_key_size_of_final != primary_key_size)
                    throw Exception(ErrorCodes::METADATA_MISMATCH,
                        "The query plan reads table {} with FINAL for the sorting key ({}) whose first {} columns are the primary key, "
                        "and the table has the sorting key ({}) whose first {} columns are the primary key on this server. "
                        "The keys were changed by ALTER, and not all servers have applied the change yet. Try again later",
                        table_id.getNameForLogs(), describe(*sorting_key_of_final), primary_key_size_of_final,
                        fmt::join(sorting_key.column_names, ", "), primary_key_size);
            }

            if (has_input_order_info
                && !read_from_merge_tree_step->requestReadingInOrder(
                    input_order_prefix_size, static_cast<int>(input_order_direction), input_order_limit))
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Coordinator asked for a read-in-order distributed read that this node refused");

            read_from_merge_tree_step->setDistributedReadParamName(std::move(distributed_read_param_name));
        }
        /// Restore the optimizer's correctness decision from the coordinator (see `serialize`).
        if (query_condition_cache_disabled)
            read_from_merge_tree_step->disableQueryConditionCache();
    }

    /// The table can change its structure after the plan was serialized, for example a column type with
    /// `ALTER ... MODIFY COLUMN`, so a read that no longer gives the header of the plan is a regular error, not
    /// a logical one. A replica of parallel replicas can deserialize the plan even after its query has finished,
    /// when it was cancelled as unused and the cancellation came after the plan.
    if (!isCompatibleHeader(*step->getOutputHeader(), *ctx.output_header))
        throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS,
            "The structure of table {} changed after the query plan was built. The plan reads {}, the table gives {}",
            table_id.getNameForLogs(), ctx.output_header->dumpStructure(), step->getOutputHeader()->dumpStructure());

    /// Need to keep shared pointer to MergeTree table till the end of plan execution
    ctx.storage_holders.push_back(storage_ptr);
    return step;
}

void registerReadFromMergeTreeStep(QueryPlanStepRegistry & registry);
void registerReadFromMergeTreeStep(QueryPlanStepRegistry & registry)
{
    /// Version 1 carries the `allow_query_condition_cache` flag bit (bit 64 of the flags byte). Every supported plan
    /// version writes it. Version 2 adds the suffix of the coordinator stream of a parallel replicas read.
    /// Version 3 carries the prefix of the sorting key of a distributed read in order, and the keys of a distributed read with FINAL.
    registry.registerStep(
        "ReadFromMergeTree",
        ReadFromMergeTree::deserialize,
        {{1, 0},
         {STEP_VERSION_WITH_READ_SUFFIX, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_PARALLEL_REPLICAS_READ_STREAM},
         {STEP_VERSION_WITH_SORTING_KEY, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_READ_IN_ORDER_SORTING_KEY}});
}

}
