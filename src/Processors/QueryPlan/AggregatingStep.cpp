#include <algorithm>
#include <cstddef>
#include <memory>
#include <ranges>
#include <unordered_set>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/TypeTree.h>
#include <Functions/FunctionFactory.h>
#include <IO/Operators.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/Merges/AggregatingSortedTransform.h>
#include <Processors/Merges/FinishAggregatingInOrderTransform.h>
#include <Processors/Merges/MergingSortedTransform.h>
#include <Core/SortCursor.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/Transforms/UniqExactInOrderTransform.h>
#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/ResizeProcessor.h>
#include <Processors/Transforms/AggregatingInOrderTransform.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Processors/Transforms/RadixUniqExactTransform.h>
#include <Processors/Transforms/CopyTransform.h>
#include <Processors/Transforms/BufferedShardByHashTransform.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/MemoryBoundMerging.h>
#include <Processors/Transforms/MergingAggregatedMemoryEfficientTransform.h>
#include <Processors/Transforms/VirtualRowTransform.h>
#include <Storages/MergeTree/MergeTreeSource.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/JSONBuilder.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>
#include <Core/ProtocolDefines.h>
#include <Core/SettingsEnums.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

namespace DB
{

namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsUInt64 aggregation_in_order_max_block_bytes;
    extern const QueryPlanSerializationSettingsBool aggregation_in_order_memory_bound_merging;
    extern const QueryPlanSerializationSettingsBool aggregation_sort_result_by_bucket_number;
    extern const QueryPlanSerializationSettingsBool collect_hash_table_stats_during_aggregation;
    extern const QueryPlanSerializationSettingsBool compile_aggregate_expressions;
    extern const QueryPlanSerializationSettingsBool empty_result_for_aggregation_by_empty_set;
    extern const QueryPlanSerializationSettingsBool enable_software_prefetch_in_aggregation;
    extern const QueryPlanSerializationSettingsOverflowModeGroupBy group_by_overflow_mode;
    extern const QueryPlanSerializationSettingsUInt64 group_by_two_level_threshold_bytes;
    extern const QueryPlanSerializationSettingsUInt64 group_by_two_level_threshold;
    extern const QueryPlanSerializationSettingsNonZeroUInt64 max_block_size;
    extern const QueryPlanSerializationSettingsUInt64 max_bytes_before_external_group_by;
    extern const QueryPlanSerializationSettingsUInt64 min_bytes_before_external_group_by;
    extern const QueryPlanSerializationSettingsUInt64 max_entries_for_hash_table_stats;
    extern const QueryPlanSerializationSettingsUInt64 max_rows_to_group_by;
    extern const QueryPlanSerializationSettingsUInt64 max_size_to_preallocate_for_aggregation;
    extern const QueryPlanSerializationSettingsUInt64 min_count_to_compile_aggregate_expression;
    extern const QueryPlanSerializationSettingsUInt64 min_free_disk_space_for_temporary_data;
    extern const QueryPlanSerializationSettingsFloat min_hit_rate_to_use_consecutive_keys_optimization;
    extern const QueryPlanSerializationSettingsBool optimize_group_by_constant_keys;
    extern const QueryPlanSerializationSettingsBool enable_producing_buckets_out_of_order_in_aggregation;
    extern const QueryPlanSerializationSettingsBool enable_parallel_single_level_merge;
    extern const QueryPlanSerializationSettingsBool enable_parallel_single_level_merge_by_index;
    extern const QueryPlanSerializationSettingsBool enable_adaptive_aggregator;
    extern const QueryPlanSerializationSettingsUInt64 adaptive_aggregator_freeze_threshold;
    extern const QueryPlanSerializationSettingsUInt64 adaptive_aggregator_freeze_threshold_bytes;
    extern const QueryPlanSerializationSettingsBool adaptive_aggregator_disable_thaw;
    extern const QueryPlanSerializationSettingsBool adaptive_aggregator_combine_arg_min_max;
    extern const QueryPlanSerializationSettingsBool serialize_string_in_memory_with_zero_byte;
    extern const QueryPlanSerializationSettingsBool enable_packed_string_keys_in_aggregation;
    extern const QueryPlanSerializationSettingsBool enable_fixed_and_packed_string_keys_in_aggregation;
    extern const QueryPlanSerializationSettingsBool use_aggregation_memory_tracker;
}

namespace Setting
{
    extern const SettingsBool use_aggregation_memory_tracker;
    extern const SettingsUInt64 min_bytes_before_external_group_by;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_DATA;
    extern const int SUPPORT_IS_DISABLED;
}

static bool memoryBoundMergingWillBeUsed(
    bool should_produce_results_in_order_of_bucket_number,
    bool memory_bound_merging_of_aggregation_results_enabled,
    SortDescription sort_description_for_merging)
{
    return should_produce_results_in_order_of_bucket_number && memory_bound_merging_of_aggregation_results_enabled && !sort_description_for_merging.empty();
}

/// Whether some `GROUP BY` key can hold values that compare equal while hashing differently. The shuffle routes
/// a row by `computeHashInto` of its keys, which hashes the stored bits, but the in-order aggregation finds
/// group boundaries with `compareAt`. For floating-point keys these disagree (`+0.0` and `-0.0`, or NaNs with
/// different payloads, are one group but get different hashes), so one group would be split between shards
/// and finalized twice. `Dynamic` and `JSON` can hold floating-point values without exposing them in the type.
static bool hasKeysWithHashInconsistentWithComparison(const Block & header, const Names & keys)
{
    return std::ranges::any_of(keys, [&](const String & key)
    {
        return anyInTypeTree(*header.getByName(key).type, [](const IDataType & type)
        {
            WhichDataType which(type);
            return which.isFloat() || which.isDynamic() || which.isObject();
        });
    });
}

static bool spillKeepsSingleLevel(const Aggregator::Params & params, bool final)
{
    return !final && params.group_by_two_level_threshold == 0 && params.group_by_two_level_threshold_bytes == 0;
}

static ITransformingStep::Traits getTraits(bool should_produce_results_in_order_of_bucket_number)
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = should_produce_results_in_order_of_bucket_number,
            .preserves_number_of_streams = false,
            .preserves_sorting = false,
        },
        {
            .preserves_number_of_rows = false,
        }
    };
}

/// Whether `AggregatedDataVariants::chooseMethod` picks a method that `is_method` accepts for `keys`.
/// A key that is not in `header` counts as a match: its type, and with it the method, is unknown.
template <typename IsMethod>
static bool keysCanChooseMethod(const Block & header, const Names & keys, IsMethod && is_method)
{
    for (const auto & key : keys)
    {
        if (!header.has(key))
            return true;
    }

    Sizes key_sizes;
    return is_method(AggregatedDataVariants::chooseMethod(header, keys, key_sizes));
}

template <typename IsMethod>
static bool aggregationCanChooseMethod(
    const Block & header, const Names & keys, const GroupingSetsParamsList & grouping_sets_params, IsMethod && is_method)
{
    if (grouping_sets_params.empty())
        return keysCanChooseMethod(header, keys, is_method);

    /// Every grouping set gets its own `Aggregator` over its own subset of the keys, so the method is chosen per set.
    for (const auto & grouping_set : grouping_sets_params)
    {
        if (keysCanChooseMethod(header, grouping_set.used_keys, is_method))
            return true;
    }

    return false;
}

bool aggregationCanUsePackedStringKeys(const Block & header, const Names & keys, const GroupingSetsParamsList & grouping_sets_params)
{
    return aggregationCanChooseMethod(
        header,
        keys,
        grouping_sets_params,
        [](AggregatedDataVariants::Type type) { return type == AggregatedDataVariants::Type::key_packed_string; });
}

bool aggregationCanUseFixedAndPackedStringKeys(
    const Block & header, const Names & keys, const GroupingSetsParamsList & grouping_sets_params)
{
    return aggregationCanChooseMethod(header, keys, grouping_sets_params, AggregatedDataVariants::isKeysAndPackedString);
}

bool aggregationCanUseSerializedKeys(const Block & header, const Names & keys, const GroupingSetsParamsList & grouping_sets_params)
{
    return aggregationCanChooseMethod(
        header,
        keys,
        grouping_sets_params,
        [](AggregatedDataVariants::Type type)
        {
            return AggregatedDataVariants::isSerialized(type) || AggregatedDataVariants::isKeysAndPackedString(type);
        });
}

bool isSortKeyPassThrough(const ActionsDAG & dag, const String & name)
{
    const auto * node = dag.tryFindInOutputs(name);
    if (!node)
        return false;

    while (node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.front();
    return node->type == ActionsDAG::ActionType::INPUT && node->result_name == name;
}

Block appendGroupingSetColumn(Block header)
{
    Block res;
    res.insert({make_intrusive<DataTypeUInt64>(), "__grouping_set"});

    for (auto & col : header)
        res.insert(std::move(col));

    return res;
}

static inline void convertToNullable(Block & header, const Names & keys)
{
    for (const auto & key : keys)
    {
        auto & column = header.getByName(key);

        column.type = makeNullableOrLowCardinalityNullableSafe(column.type);
        column.column = makeNullableOrLowCardinalityNullableSafe(column.column);
    }
}

Block generateOutputHeader(const Block & input_header, const Names & keys, bool use_nulls)
{
    auto header = appendGroupingSetColumn(input_header);
    if (use_nulls)
        convertToNullable(header, keys);
    return header;
}


Block AggregatingStep::appendGroupingColumn(const Block & block, const Names & keys, bool has_grouping, bool use_nulls)
{
    if (!has_grouping)
        return block;

    return generateOutputHeader(block, keys, use_nulls);
}

AggregatingStep::AggregatingStep(
    const SharedHeader & input_header_,
    Aggregator::Params params_,
    GroupingSetsParamsList grouping_sets_params_,
    bool final_,
    size_t max_block_size_,
    size_t aggregation_in_order_max_block_bytes_,
    size_t merge_threads_,
    size_t temporary_data_merge_threads_,
    bool storage_has_evenly_distributed_read_,
    bool group_by_use_nulls_,
    SortDescription sort_description_for_merging_,
    SortDescription group_by_sort_description_,
    bool should_produce_results_in_order_of_bucket_number_,
    bool memory_bound_merging_of_aggregation_results_enabled_,
    bool explicit_sorting_required_for_aggregation_in_order_)
    : ITransformingStep(
        input_header_,
        std::make_shared<const Block>(appendGroupingColumn(params_.getHeader(*input_header_, final_), params_.keys, !grouping_sets_params_.empty(), group_by_use_nulls_)),
        getTraits(should_produce_results_in_order_of_bucket_number_),
        false)
    , params(std::move(params_))
    , grouping_sets_params(std::move(grouping_sets_params_))
    , final(final_)
    , max_block_size(max_block_size_)
    , aggregation_in_order_max_block_bytes(aggregation_in_order_max_block_bytes_)
    , merge_threads(merge_threads_)
    , temporary_data_merge_threads(temporary_data_merge_threads_)
    , storage_has_evenly_distributed_read(storage_has_evenly_distributed_read_)
    , group_by_use_nulls(group_by_use_nulls_)
    , sort_description_for_merging(std::move(sort_description_for_merging_))
    , group_by_sort_description(std::move(group_by_sort_description_))
    , should_produce_results_in_order_of_bucket_number(should_produce_results_in_order_of_bucket_number_)
    , memory_bound_merging_of_aggregation_results_enabled(memory_bound_merging_of_aggregation_results_enabled_)
    , explicit_sorting_required_for_aggregation_in_order(explicit_sorting_required_for_aggregation_in_order_)
{
}

void AggregatingStep::applyOrder(SortDescription sort_description_for_merging_, SortDescription group_by_sort_description_)
{
    sort_description_for_merging = std::move(sort_description_for_merging_);
    group_by_sort_description = std::move(group_by_sort_description_);
    explicit_sorting_required_for_aggregation_in_order = false;
    /// The in-order executors (`FinalizeAggregatedTransform`, `MergingAggregatedBucketTransform`)
    /// never reach `Aggregator::mergeAndConvertOneBucketToChunk` or
    /// `Aggregator::convertOneBucketToChunkTopK`, so the top-K threshold merge and the bucket-local
    /// Top-K conversion set by the first optimization pass would be silent no-ops there. Drop them,
    /// so that the plan does not claim an optimization the pipeline does not perform.
    params.threshold_top_k.reset();
    params.bucket_top_k = 0;
    params.result_bucket_top_k = 0;

    /// AggregatingInOrderTransform assumes every run of the sorted key columns yields at least one group,
    /// which the GROUP BY top-K heap breaks by skipping rows.
    params.top_k.reset();
    /// The in-order pipeline has no two-level conversion to run the bucket-local Top-K in.
    params.bucket_top_k = 0;
    params.result_bucket_top_k = 0;
}

bool AggregatingStep::supportsDataflowStatisticsCollection() const
{
    /// `recordAggregationStateSizes` refuses to measure the single state of an aggregation without keys that owns
    /// memory (`uniqExact`), so such a query never gets statistics. Refuse it before the plan with parallel replicas is built.
    if (params.keys.empty()
        && std::ranges::any_of(params.aggregates, [](const auto & aggregate) { return !aggregate.function->hasTrivialDestructor(); }))
        return false;
    return grouping_sets_params.empty();
}

void AggregatingStep::applyTopKOptimization(Aggregator::Params::TopKParams top_k)
{
    params.top_k = std::move(top_k);
}

void AggregatingStep::setTopKThresholdTracker(TopKThresholdTrackerPtr threshold_tracker)
{
    if (!params.top_k)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot set a top-K threshold tracker on an aggregation without the top-K optimization");
    params.top_k->threshold_tracker = std::move(threshold_tracker);
}

VectorWithMemoryTracking<size_t> AggregatingStep::getStepGroups() const
{
    return {
        static_cast<size_t>(AggregatingStage::PartialAggregation),
        static_cast<size_t>(AggregatingStage::FinalAggregation),
        static_cast<size_t>(AggregatingStage::Scatter)
    };
}

String AggregatingStep::getStepGroupName(size_t group) const
{
    switch (static_cast<AggregatingStage>(group))
    {
        case AggregatingStage::PartialAggregation: return "partial aggregation";
        case AggregatingStage::FinalAggregation: return "final aggregation";
        case AggregatingStage::Scatter: return "scatter";
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown AggregatingStep group {}", group);
}

static StepAnalysisReport aggregationAnalysisReport(StepProcessors step_processors)
{
    /// The transforms of one aggregation share an aggregator; grouping sets have one per set.
    UnorderedSetWithMemoryTracking<const Aggregator *> aggregators;
    UInt64 peak_memory = 0;
    bool tracked = false;
    for (const auto * processor : step_processors)
    {
        /// The radix partitioned `uniqExact` has one state for all its transforms.
        if (const auto * route_transform = typeid_cast<const RadixUniqExactRouteTransform *>(processor))
        {
            if (auto peak = route_transform->getState().getPeakMemoryUsage())
            {
                peak_memory += *peak;
                tracked = true;
            }
            break;
        }

        const auto * aggregating_transform = typeid_cast<const AggregatingTransform *>(processor);
        if (!aggregating_transform)
            continue;

        const auto & aggregator = aggregating_transform->getAggregator();
        if (!aggregators.insert(&aggregator).second)
            continue;

        if (auto peak = aggregator.getPeakMemoryUsage())
        {
            peak_memory += *peak;
            tracked = true;
        }
    }

    if (!tracked)
        return {};

    MetricList memory_metrics;
    memory_metrics.emplace_back(MetricKey::Bytes, peak_memory);
    return {{MetricGroupKey::Memory, std::move(memory_metrics)}};
}

StepAnalyzer AggregatingStep::makeAnalyzer() const
{
    StepAnalyzer analyzer = IQueryPlanStep::makeAnalyzer();
    analyzer.reporter = aggregationAnalysisReport;
    return analyzer;
}

const SortDescription & AggregatingStep::getSortDescription() const
{
    if (memoryBoundMergingWillBeUsed())
        return group_by_sort_description;

    return IQueryPlanStep::getSortDescription();
}

static void updateThreadsValues(
    size_t & new_merge_threads,
    size_t & new_temporary_data_merge_threads,
    Aggregator::Params & params,
    const BuildQueryPipelineSettings & settings)
{
    /// Update values from settings if plan was deserialized.
    if (new_merge_threads == 0)
        new_merge_threads = settings.max_threads;

    if (new_temporary_data_merge_threads == 0)
        new_temporary_data_merge_threads = settings.aggregation_memory_efficient_merge_threads;
    if (new_temporary_data_merge_threads == 0)
        new_temporary_data_merge_threads = new_merge_threads;

    if (params.max_threads == 0)
        params.max_threads = settings.max_threads;
}

ActionsDAG AggregatingStep::makeCreatingMissingKeysForGroupingSetDAG(
    const Block & in_header,
    const Block & out_header,
    const GroupingSetsParamsList & grouping_sets_params,
    UInt64 group,
    bool group_by_use_nulls)
{
    /// Here we create a DAG which fills missing keys and adds `__grouping_set` column
    ActionsDAG dag(in_header.getColumnsWithTypeAndName());
    ActionsDAG::NodeRawConstPtrs outputs;
    outputs.reserve(out_header.columns() + 1);

    ColumnConst::Ptr grouping_col = ColumnConst::create(ColumnUInt64::create(1, group), 0);
    const auto * grouping_node = &dag.addColumn(
        std::move(grouping_col), make_intrusive<DataTypeUInt64>(), "__grouping_set");

    grouping_node = &dag.materializeNode(*grouping_node);
    outputs.push_back(grouping_node);

    const auto & missing_columns = grouping_sets_params[group].missing_keys;
    const auto & used_keys = grouping_sets_params[group].used_keys;

    auto to_nullable_function = FunctionFactory::instance().get("toNullable", nullptr);
    for (size_t i = 0; i < out_header.columns(); ++i)
    {
        const auto & col = out_header.getByPosition(i);
        const auto missing_it = std::find_if(
            missing_columns.begin(), missing_columns.end(), [&](const auto & missing_col) { return missing_col == col.name; });
        const auto used_it = std::find_if(
            used_keys.begin(), used_keys.end(), [&](const auto & used_col) { return used_col == col.name; });
        if (missing_it != missing_columns.end())
        {
            auto column_with_default = col.column->cloneEmpty();
            col.type->insertDefaultInto(*column_with_default);
            column_with_default->finalize();

            ColumnConst::Ptr column = ColumnConst::create(std::move(column_with_default), 0);
            const auto * node = &dag.addColumn(std::move(column), col.type, col.name);
            node = &dag.materializeNode(*node);
            outputs.push_back(node);
        }
        else
        {
            const auto * column_node = dag.getOutputs()[in_header.getPositionByName(col.name)];
            if (used_it != used_keys.end() && group_by_use_nulls && removeLowCardinality(column_node->result_type)->canBeInsideNullable())
                outputs.push_back(&dag.addFunction(to_nullable_function, { column_node }, col.name));
            else
                outputs.push_back(column_node);
        }
    }

    dag.getOutputs().swap(outputs);
    return dag;
}

const char * AggregatingStep::adaptiveAggregatorRejectionReason(const QueryPipelineBuilder & pipeline) const
{
    if (!params.enable_adaptive_aggregator)
        return "disabled by the setting";

    if (params.only_merge)
        return "the step only merges";


    /// TODO (nihalzp): Support the break and any overflow modes and the overflow row.
    if (params.max_rows_to_group_by != 0 && params.group_by_overflow_mode != OverflowMode::THROW)
        return "a dropping group-by limit mode is set";

    if (params.overflow_row)
        return "the overflow row is set";

    if (params.keys_size < 1)
        return "the aggregation has no keys";

    /// The merge adds the staged rows of every thread to the same states, and a thawed table holds rows newer than the
    /// records its thread staged before, so a state does not receive its rows in order. The factory gives a combinator
    /// the properties of its nested function.
    for (const auto & aggregate : params.aggregates)
    {
        const auto properties
            = AggregateFunctionFactory::instance().tryGetProperties(aggregate.function->getName(), NullsAction::EMPTY);
        if (properties && properties->requires_ordered_rows_per_state)
            return "an aggregate function needs the rows of each state in order";
    }

    if (!sort_description_for_merging.empty())
        return "the aggregation is in order";

    if (!grouping_sets_params.empty())
        return "grouping sets are used";

    if (should_produce_results_in_order_of_bucket_number)
        return "the output must be bucket-ordered";

    if (skip_merging)
        return "the merge phase is skipped";

    if (!final && params.group_by_two_level_threshold == 0 && params.group_by_two_level_threshold_bytes == 0)
        return "two-level aggregation is disabled for a partial aggregation";

    /// The verdict of a prior run found the staged streams repeat-dominated (see
    /// `Aggregator::adaptiveStagingVerdict`): freezing cannot pay for this query, so do not engage it again.
    /// The verdict lives in the hash-table statistics; a run without it takes the ordinary path with the
    /// statistics-driven initialization, exactly as if the feature were off. A run that may not thaw does not
    /// ask: the verdict is the thaw's. A run with the top-K pruning asks for the verdict of its own runs,
    /// because it keeps its statistics apart from those of the query without its `LIMIT` (see
    /// `setAggregationHashTableCacheKeys`). A run with one stream, which has a lone producer, and a run with
    /// several ask for the verdict of their own kind, because the two thaw by different bounds (see
    /// `AggregationEntry`).
    if (params.stats_collecting_params.isCollectionAndUseEnabled() && params.adaptiveMayThaw())
    {
        const auto hint = getHashTablesStatistics<AggregationEntry>().getSizeHint(params.stats_collecting_params);
        if (hint && hint->adaptiveStagingRepeatDominated(/*lone_producer=*/pipeline.getNumStreams() == 1))
            return "a prior run measured the staged streams as repeat-dominated";
    }

    /// TODO (nihalzp): Support LowCardinality keys.
    for (const auto & key : params.keys)
    {
        if (pipeline.getHeader().getByName(key).type->lowCardinality())
            return "a key is LowCardinality";
    }

    Sizes key_sizes;
    const auto method = AggregatedDataVariants::chooseMethod(pipeline.getHeader(), params.keys, key_sizes);
    if (!AggregatedDataVariants::isConvertibleToTwoLevel(method))
        return "the aggregation method has no two-level form";

    return nullptr;
}

bool AggregatingStep::canUseRadixUniqExact() const
{
    if (!final || !grouping_sets_params.empty() || !sort_description_for_merging.empty() || skip_merging || params.only_merge
        || params.overflow_row || !params.keys.empty() || params.aggregates.size() != 1)
        return false;

    const auto & aggregate = params.aggregates[0];
    const bool has_internal_nulls = std::any_of(
        aggregate.function->getArgumentTypes().begin(),
        aggregate.function->getArgumentTypes().end(),
        [](const auto & type) { return canContainNull(*type) && !type->isNullable(); });
    return !has_internal_nulls
        && aggregate.function->getName() == "uniqExact" && aggregate.parameters.empty() && aggregate.argument_names.size() == 1
        && WhichDataType(aggregate.function->getResultType()).isUInt64();
}

void AggregatingStep::buildRadixUniqExact(
    QueryPipelineBuilder & pipeline,
    const AggregatingTransformParamsPtr & transform_params,
    size_t max_threads,
    size_t new_temporary_data_merge_threads,
    const StatsCollectingParams & stats_collecting_params) const
{
    const auto & aggregator_params = transform_params->params;
    const auto & aggregate = aggregator_params.aggregates[0];
    const auto & output_header = transform_params->getHeader();

    const auto & input_header = pipeline.getHeader();
    const auto & argument = input_header.getByName(aggregate.argument_names[0]);
    const size_t num_streams = pipeline.getNumStreams();
    /// The keys spill with the same settings as the ordinary aggregation, for consistency. Currently the ordinary
    /// aggregation never spills this query: without `GROUP BY` it has no two-level form, which spilling needs. Keep it in
    /// mind if its spilling evolves.
    auto state = createRadixUniqExactState(
        *argument.type,
        num_streams,
        stats_collecting_params,
        {.max_bytes = aggregator_params.max_bytes_before_external_group_by,
         .min_bytes = aggregator_params.min_bytes_before_external_group_by,
         .min_free_disk_space = aggregator_params.min_free_disk_space,
         .tmp_data_scope = aggregator_params.tmp_data_scope});

    const size_t key_position = input_header.getPositionByName(argument.name);
    auto result_header = std::make_shared<const Block>(output_header);

    size_t stream = 0;
    pipeline.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<RadixUniqExactRouteTransform>(header, result_header, state, stream++, key_position);
    });

    /// The builds read the spilled keys back, and their memory adds up, so they run in as many threads as the ordinary
    /// aggregation merges its temporary data with.
    size_t num_builders = std::min(max_threads, state->numBuckets());
    if (aggregator_params.max_bytes_before_external_group_by && aggregator_params.tmp_data_scope)
        num_builders = std::min(num_builders, std::max<size_t>(new_temporary_data_merge_threads, 1));
    pipeline.transform([&](OutputPortRawPtrs ports)
    {
        auto barrier = std::make_shared<RadixUniqExactBarrierTransform>(result_header, ports.size(), num_builders);
        Processors processors{barrier};

        auto input = barrier->getInputs().begin();
        for (auto * port : ports)
            connect(*port, *input++);

        for (auto & output : barrier->getOutputs())
        {
            auto builder = std::make_shared<RadixUniqExactBuildTransform>(result_header, state);
            connect(output, builder->getInputs().front());
            processors.push_back(std::move(builder));
        }
        return processors;
    });

    pipeline.resize(1);
    pipeline.addTransform(std::make_shared<RadixUniqExactSumTransform>(
        result_header, state, aggregator_params.empty_result_for_aggregation_by_empty_set));
}

namespace
{

/// Turns the blocks of a two-level aggregation into single-level ones: they keep their groups, but lose the number of
/// the bucket. See `AggregatingStep::transformPipeline`.
class ForgetAggregationBucketsTransform final : public ISimpleTransform
{
public:
    explicit ForgetAggregationBucketsTransform(SharedHeader header)
        : ISimpleTransform(header, header, false)
    {
    }

    String getName() const override { return "ForgetAggregationBucketsTransform"; }

protected:
    void transform(Chunk & chunk) override
    {
        auto info = chunk.getChunkInfos().extract<AggregatedChunkInfo>();
        if (!info)
            return;

        /// The info may be shared with another chunk, so it is not modified in place.
        auto single_level_info = std::make_shared<AggregatedChunkInfo>();
        single_level_info->is_overflows = info->is_overflows;
        single_level_info->chunk_num = info->chunk_num;
        chunk.getChunkInfos().add(std::move(single_level_info));
    }
};

}

void AggregatingStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    /// Both thresholds at `0` disable two-level aggregation, and this is also how the servers of a cluster fence
    /// the two-level buckets off when they could number them differently: an initiator or a shard of an older
    /// revision (`DBMS_MIN_REVISION_WITH_CURRENT_AGGREGATION_VARIANT_SELECTION_METHOD`), a serialized plan from an
    /// older initiator (see `deserialize`), or a setting of the aggregation method changed by the constraints of a
    /// shard. But a spill to disk converts the table to two-level regardless of the thresholds (see
    /// `Aggregator::spill`), and the external merge then emits numbered buckets. The server that merges them would
    /// combine them with its own buckets of the same numbers, and return a group once per numbering. So the numbers
    /// are dropped from the result of a partial aggregation, and the server that merges it splits the blocks into
    /// buckets itself.
    const bool forget_buckets = !final && params.group_by_two_level_threshold == 0 && params.group_by_two_level_threshold_bytes == 0;

    transformPipelineImpl(pipeline, settings);

    if (forget_buckets)
    {
        QueryPipelineProcessorsCollector collector(pipeline, this);
        pipeline.addSimpleTransform([](const SharedHeader & header) { return std::make_shared<ForgetAggregationBucketsTransform>(header); });
        auto added_processors = collector.detachProcessors(static_cast<size_t>(AggregatingStage::PartialAggregation));
        /// The last of the lists that `describePipeline` prints.
        auto & processors = !aggregating.empty() ? aggregating : (!aggregating_sorted.empty() ? aggregating_sorted : aggregating_in_order);
        processors.insert(processors.end(), added_processors.begin(), added_processors.end());
    }
}

void AggregatingStep::transformPipelineImpl(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    size_t new_merge_threads = merge_threads;
    size_t new_temporary_data_merge_threads = temporary_data_merge_threads;
    updateThreadsValues(new_merge_threads, new_temporary_data_merge_threads, params, settings);

    /// If the read step deliberately reduced the stream count (e.g. ReadFromMergeTree
    /// chose fewer streams because data is small), don't expand beyond what was produced.
    /// This avoids overhead from mostly-empty streams in subsequent steps.
    /// Note: must be computed after updateThreadsValues, which resolves params.max_threads from 0 to settings.max_threads.
    const size_t max_threads = pipeline.getReadStreamCountWasReduced()
        ? std::min(params.max_threads, pipeline.getNumStreams())
        : params.max_threads;

    /// Clear after use so it does not leak into downstream JOIN/UNION pipeline compositions.
    pipeline.setReadStreamCountWasReduced(false);

    QueryPipelineProcessorsCollector collector(pipeline, this);

    /// Forget about current totals and extremes. They will be calculated again after aggregation if needed.
    pipeline.dropTotalsAndExtremes();

    bool allow_to_use_two_level_group_by = pipeline.getNumStreams() > 1 || params.max_bytes_before_external_group_by != 0;

    /// optimize_aggregation_in_order
    if (!sort_description_for_merging.empty())
    {
        /// two-level aggregation is not supported anyway for in order aggregation.
        allow_to_use_two_level_group_by = false;

        /// It is incorrect for in order aggregation.
        params.stats_collecting_params.disable();

        /// Aggregation in order rebuilds the aggregation-method state for every run of equal
        /// order-key values, so the whole-block `prealloc_serialized` method would make it
        /// quadratic. Fall back to the plain `serialized` method (see `Params::aggregation_in_order`).
        params.aggregation_in_order = true;
    }

    /// Reads the thresholds of the settings, before the zeroing below.
    params.spill_keeps_single_level = spillKeepsSingleLevel(params, final);
    if (!allow_to_use_two_level_group_by)
    {
        params.group_by_two_level_threshold = 0;
        params.group_by_two_level_threshold_bytes = 0;
    }

    const char * adaptive_rejection = adaptiveAggregatorRejectionReason(pipeline);
    const bool use_adaptive_aggregator = adaptive_rejection == nullptr;
    if (!use_adaptive_aggregator && params.enable_adaptive_aggregator)
        LOG_TRACE(getLogger("AggregatingStep"), "Adaptive aggregation is not engaged: {}", adaptive_rejection);
    params.enable_adaptive_aggregator = use_adaptive_aggregator;

    /** Two-level aggregation is useful in two cases:
      * 1. Parallel aggregation is done, and the results should be merged in parallel.
      * 2. An aggregation is done with store of temporary data on the disk, and they need to be merged in a memory efficient way.
      */
    /// The kept-keys cutoff and external aggregation are mutually exclusive at runtime,
    /// arbitrated through this control shared by every stream and every branch below
    /// (see `Aggregator::Params::SharedKeptKeysControl`).
    if (params.shared_kept_keys_for_overflow_any)
        params.shared_kept_keys_control = std::make_shared<Aggregator::Params::SharedKeptKeysControl>();

    /// A copy of the step can become partial after the plan optimization.
    const bool use_uniq_exact_in_order = !uniq_exact_in_order.empty() && canUseRadixUniqExact();
    const bool use_radix_uniq_exact = settings.optimize_uniq_exact_radix_partitioning && canUseRadixUniqExact();

    /// Of the aggregations without keys, only the radix partitioned `uniqExact` uses the statistics.
    const StatsCollectingParams radix_uniq_exact_stats_params = params.stats_collecting_params;
    if (params.keys.empty())
        params.stats_collecting_params.disable();

    const auto & src_header = pipeline.getSharedHeader();
    /// Only a final aggregation carries the bucket-local Top-K (see `setFinal`): the adaptive merge prunes by the
    /// counts of the final conversion, so a partial aggregation with it would drop groups.
    chassert(final || !params.bucket_top_k);
    chassert(final || !params.result_bucket_top_k);
    auto transform_params = std::make_shared<AggregatingTransformParams>(src_header, std::move(params), final);

    if (use_uniq_exact_in_order)
    {
        const auto & aggregator_params = transform_params->params;
        const size_t key_position = pipeline.getHeader().getPositionByName(aggregator_params.aggregates[0].argument_names[0]);
        auto result_header = std::make_shared<const Block>(transform_params->getHeader());
        if (uniq_exact_in_order_disjoint_streams)
        {
            /// Each stream is sorted, and no value is in two streams: count them in parallel and add up the counts.
            pipeline.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<UniqExactInOrderTransform>(
                    header,
                    result_header,
                    key_position,
                    uniq_exact_in_order[0].direction,
                    uniq_exact_in_order[0].nulls_direction,
                    aggregator_params.aggregates[0].function,
                    /*empty_result_for_empty_set=*/true);
            });
            pipeline.resize(1);
            pipeline.addTransform(
                std::make_shared<UniqExactInOrderSumTransform>(result_header, aggregator_params.empty_result_for_aggregation_by_empty_set));
            aggregating = collector.detachProcessors(static_cast<size_t>(AggregatingStage::PartialAggregation));
            return;
        }

        if (pipeline.getNumStreams() > 1)
        {
            pipeline.addTransform(std::make_shared<MergingSortedTransform>(
                pipeline.getSharedHeader(),
                pipeline.getNumStreams(),
                uniq_exact_in_order,
                max_block_size,
                /*max_block_size_bytes=*/0,
                /*max_dynamic_subcolumns*/ std::nullopt,
                SortingQueueStrategy::Batch));
        }
        pipeline.addTransform(std::make_shared<UniqExactInOrderTransform>(
            pipeline.getSharedHeader(),
            result_header,
            key_position,
            uniq_exact_in_order[0].direction,
            uniq_exact_in_order[0].nulls_direction,
            aggregator_params.aggregates[0].function,
            aggregator_params.empty_result_for_aggregation_by_empty_set));
        aggregating = collector.detachProcessors(static_cast<size_t>(AggregatingStage::PartialAggregation));
        return;
    }

    if (use_radix_uniq_exact)
    {
        buildRadixUniqExact(pipeline, transform_params, max_threads, new_temporary_data_merge_threads, radix_uniq_exact_stats_params);
        aggregating = collector.detachProcessors(static_cast<size_t>(AggregatingStage::PartialAggregation));
        return;
    }

    if (!grouping_sets_params.empty())
    {
        const size_t grouping_sets_size = grouping_sets_params.size();

        const size_t streams = pipeline.getNumStreams();

        auto input_header = std::make_shared<const Block>(pipeline.getHeader());

        if (grouping_sets_size > 1)
        {
            pipeline.transform([&](const OutputPortRawPtrs & ports)
            {
                Processors copiers;

                for (auto * port : ports)
                {
                    auto copier = std::make_shared<CopyTransform>(input_header, grouping_sets_size);
                    connect(*port, copier->getInputPort());
                    copiers.push_back(copier);
                }

                return copiers;
            });
        }

        /// The per-set results are spread over `max_threads` streams below, so split a small single-level
        /// result of each set for that width as for an ordinary aggregation.
        const size_t grouping_sets_output_streams = should_produce_results_in_order_of_bucket_number ? 1 : params.max_threads;

        pipeline.transform([&](OutputPortRawPtrs ports)
        {
            chassert(streams * grouping_sets_size == ports.size());
            Processors processors;
            for (size_t i = 0; i < grouping_sets_size; ++i)
            {
                Aggregator::Params params_for_set = transform_params->params.cloneWithKeys(grouping_sets_params[i].used_keys, false);
                auto transform_params_for_set = std::make_shared<AggregatingTransformParams>(src_header, std::move(params_for_set), final);

                if (streams > 1)
                {
                    auto many_data = std::make_shared<ManyAggregatedData>(streams);
                    for (size_t j = 0; j < streams; ++j)
                    {
                        auto aggregation_for_set = std::make_shared<AggregatingTransform>(
                            input_header,
                            transform_params_for_set,
                            many_data,
                            j,
                            new_merge_threads,
                            new_temporary_data_merge_threads,
                            should_produce_results_in_order_of_bucket_number,
                            skip_merging,
                            nullptr,
                            grouping_sets_output_streams);
                        // For each input stream we have `grouping_sets_size` copies, so port index
                        // for transform #j should skip ports of first (j-1) streams.
                        connect(*ports[i + grouping_sets_size * j], aggregation_for_set->getInputs().front());
                        ports[i + grouping_sets_size * j] = &aggregation_for_set->getOutputs().front();
                        processors.push_back(aggregation_for_set);
                    }
                }
                else
                {
                    auto aggregation_for_set
                        = std::make_shared<AggregatingTransform>(input_header, transform_params_for_set, dataflow_cache_updater, grouping_sets_output_streams);
                    connect(*ports[i], aggregation_for_set->getInputs().front());
                    ports[i] = &aggregation_for_set->getOutputs().front();
                    processors.push_back(aggregation_for_set);
                }
            }

            if (streams > 1)
            {
                OutputPortRawPtrs new_ports;
                new_ports.reserve(grouping_sets_size);

                for (size_t i = 0; i < grouping_sets_size; ++i)
                {
                    size_t output_it = i;
                    auto resize = std::make_shared<ResizeProcessor>(ports[output_it]->getSharedHeader(), streams, 1);
                    auto & inputs = resize->getInputs();

                    for (auto input_it = inputs.begin(); input_it != inputs.end(); output_it += grouping_sets_size, ++input_it)
                        connect(*ports[output_it], *input_it);
                    new_ports.push_back(&resize->getOutputs().front());
                    processors.push_back(resize);
                }

                ports.swap(new_ports);
            }

            chassert(ports.size() == grouping_sets_size);
            auto output_header = transform_params->getHeader();
            if (group_by_use_nulls)
                convertToNullable(output_header, params.keys);

            for (size_t set_counter = 0; set_counter < grouping_sets_size; ++set_counter)
            {
                const auto & header = ports[set_counter]->getSharedHeader();

                auto dag = makeCreatingMissingKeysForGroupingSetDAG(*header, output_header, grouping_sets_params, set_counter, group_by_use_nulls);
                auto expression = std::make_shared<ExpressionActions>(std::move(dag), settings.getActionsSettings());
                auto transform = std::make_shared<ExpressionTransform>(header, expression);

                connect(*ports[set_counter], transform->getInputPort());
                processors.emplace_back(std::move(transform));
            }

            return processors;
        });

        /// After grouping sets aggregation, the stream count equals grouping_sets_size (typically 2-3),
        /// which is artificially low and unrelated to data volume. Always expand to the full max_threads
        /// (ignoring the read-stream-reduced cap) so downstream steps can process the result in parallel.
        pipeline.resize(params.max_threads);

        aggregating = collector.detachProcessors(static_cast<size_t>(AggregatingStage::PartialAggregation));
        return;
    }

    if (!sort_description_for_merging.empty())
    {
        /// We don't rely here on input_stream.sort_description because it is not correctly propagated for now in all cases
        /// see https://github.com/ClickHouse/ClickHouse/pull/45892#discussion_r1094503048
        if (explicit_sorting_required_for_aggregation_in_order)
        {
            /// We don't really care about optimality of this sorting, because it's required only in fairly marginal cases.
            SortingStep::fullSortStreams(
                pipeline, SortingStep::Settings(params.max_block_size), sort_description_for_merging, 0 /* limit */);
        }

        /// Shuffled aggregation-in-order.
        /// The default in-order pipeline funnels every partially-aggregated stream through a single
        /// FinishAggregatingInOrderTransform, which serializes the finish/merge stage and caps the whole
        /// aggregation at a couple of cores. Instead, reshuffle-then-merge: scatter each sorted input stream
        /// by hash(GROUP BY keys) into `num_shards` groups, merge each group back into a single sorted
        /// stream (disjoint keys across groups), then run streaming in-order aggregation on each group in
        /// parallel. This parallelizes aggregation-in-order across threads while keeping its bounded memory
        /// (the reshuffle uses back-pressure with progress markers, see `BufferedShardByHashTransform`). The output
        /// is no longer globally ordered by the GROUP BY keys, so this is only used when the order is not
        /// relied upon downstream (see the gate below).
        /// The order in which the rows of one group reach the aggregate function is preserved, so aggregates
        /// that are a pure function of that order (`groupArray`, `any`, `anyLast`) are not affected: the
        /// per-shard `MergingSortedTransform` merges on `InputOrderInfo::sort_description_for_merging`, which
        /// is always a prefix of the GROUP BY keys, so all rows of one group compare equal in that merge and,
        /// as `SortCursor` breaks such ties by input index, it can only concatenate whole per-input runs in
        /// input order - exactly what the funnel path does, where
        /// `FinishAggregatingInOrderAlgorithm::addToAggregation` appends each input's slice in input order
        /// (see 05055_aggregation_in_order_shuffle_order_dependent_aggregates). What is preserved is the order
        /// the funnel produces for the *same* input streams; aggregation-in-order does not define a per-group
        /// order beyond that on its own, since which rows one stream carries already depends on `max_threads`
        /// and on `read_in_order_two_level_merge_threshold`.
        /// Any other aggregate that depends on how the partial states are combined can still differ: the funnel
        /// path accumulates one partial state per input stream and merges them, while here each group is
        /// accumulated in a single state over the merged rows and never merged. E.g. `sum` over `Float*` builds
        /// a different addition tree and can differ in the last bits; approximate aggregates (`quantile*`,
        /// `topK`), the element order of `groupUniqArray` and the choice among ties of `argMax` can differ as
        /// well (see `QueryOracleChecker` and 05259_aggregation_in_order_shuffle_merge_sensitive_aggregates).
        /// That is the non-determinism these aggregates already have across `max_threads` (on the funnel path
        /// alone, `sum(toFloat64(v) / 3)` differs between `max_threads = 8` and `max_threads = 2`), not
        /// something this optimization introduces.
        /// aggregation-in-order does not enforce `max_rows_to_group_by`: it keeps only a bounded working set
        /// of keys (completed groups are streamed out as the sorted input advances), so neither the streaming
        /// per-shard path (executeOnBlockSmall / mergeOnBlockSmall) nor the ordinary funnel path (whose
        /// MergingAggregatedBucketTransform merges each bucket via Aggregator::mergeBlocks) ever calls
        /// Aggregator::checkLimits. To keep this experimental optimization from changing the observable
        /// behavior of a query that sets the limit, do not use it when `max_rows_to_group_by` is set (fall
        /// back to the ordinary aggregation-in-order pipeline).
        const bool has_virtual_rows = std::ranges::any_of(pipeline.getProcessors(), [](const auto & processor)
        {
            if (typeid_cast<const VirtualRowTransform *>(processor.get()))
                return true;

            const auto * source = typeid_cast<const MergeTreeSource *>(processor.get());
            return source && source->hasVirtualRowConversions();
        });

        const bool use_shuffle_in_order
            = settings.aggregation_in_order_shuffle
            && !memoryBoundMergingWillBeUsed()
            && !should_produce_results_in_order_of_bucket_number
            && limit_hint == 0
            && !skip_merging
            && transform_params->params.max_rows_to_group_by == 0
            /// Virtual rows steer the ordinary merging transform toward the next primary-key range. The
            /// reshuffle turns one input chunk into separate shard chunks, so it cannot preserve that stream
            /// metadata for every shard merge. Check both pipeline carriers: `VirtualRowTransform` inserts an
            /// initial boundary, while `MergeTreeSource` can emit later per-block boundaries directly. Both
            /// are already present here: the child steps build their part of the pipeline first, so
            /// `ReadFromMergeTree` has installed the conversions on its sources by the time this step runs.
            /// Do not gate on the `read_in_order_use_virtual_row_per_block` setting itself - it is enabled
            /// per profile and says nothing about whether the current pipeline actually plans virtual rows.
            && !has_virtual_rows
            && max_threads > 1
            && pipeline.getNumStreams() > 1
            /// The reshuffle wires an intermediate graph of `num_streams * num_shards`
            /// (== getNumStreams() * max_threads) scatter->merge ports. On very wide pipelines this fan-out
            /// makes pipeline construction itself a memory/time regression before aggregation begins, so bail
            /// out to the ordinary in-order funnel above the same threshold the (now removed) sharded
            /// aggregation used.
            && pipeline.getNumStreams() * max_threads < 100'000
            /// Every row of an in-order group must be routed to the same shard.
            && !hasKeysWithHashInconsistentWithComparison(pipeline.getHeader(), transform_params->params.keys);

        if (use_shuffle_in_order)
        {
            const size_t num_shards = max_threads;
            const size_t num_streams = pipeline.getNumStreams();
            auto stream_header = pipeline.getSharedHeader();

            ColumnNumbers key_columns;
            key_columns.reserve(transform_params->params.keys.size());
            for (const auto & key : transform_params->params.keys)
                key_columns.push_back(stream_header->getPositionByName(key));

            /// The columns the per-shard merges below sort by: the scatter sends their values as progress markers.
            ColumnNumbers sorting_columns;
            sorting_columns.reserve(sort_description_for_merging.size());
            for (const auto & column_desc : sort_description_for_merging)
                sorting_columns.push_back(stream_header->getPositionByName(column_desc.column_name));

            /// Stage 1: reshuffle. Scatter each sorted stream by hash(keys) into num_shards (order is
            /// preserved per output), producing num_shards groups of num_streams sorted sub-streams that
            /// are non-intersecting by key across groups. Then merge each group's sub-streams back into a
            /// single sorted stream. Scatter + merge are added in one transform() so the intermediate
            /// num_streams * num_shards port count does not inflate the pipeline's parallelism limit.
            ///
            /// A per-shard sorted merge is a *selective* consumer (it waits for the smallest key among all of its
            /// inputs), so plain back-pressure between the scatters and the merges could deadlock. The scatters
            /// break the cycle by sending virtual rows with the current position of their stream to the merges
            /// that wait for them, so the memory stays bounded by a few chunks per scatter without any limit to
            /// enforce (see `BufferedShardByHashTransform`).
            pipeline.transform([&](OutputPortRawPtrs ports)
            {
                chassert(ports.size() == num_streams);
                Processors processors;

                /// scatter_outputs[stream * num_shards + shard]
                VectorWithMemoryTracking<OutputPort *> scatter_outputs;
                scatter_outputs.reserve(num_streams * num_shards);
                for (size_t stream = 0; stream < num_streams; ++stream)
                {
                    auto scatter_transform = std::make_shared<BufferedShardByHashTransform>(
                        stream_header, num_shards, key_columns, sorting_columns, max_block_size);
                    connect(*ports[stream], scatter_transform->getInputs().front());
                    for (auto & output : scatter_transform->getOutputs())
                        scatter_outputs.push_back(&output);
                    processors.push_back(std::move(scatter_transform));
                }

                for (size_t shard = 0; shard < num_shards; ++shard)
                {
                    auto merge = std::make_shared<MergingSortedTransform>(
                        stream_header, num_streams, sort_description_for_merging,
                        max_block_size, /*max_block_size_bytes=*/ 0,
                        /*max_dynamic_subcolumns=*/ std::nullopt,
                        SortingQueueStrategy::Batch,
                        /*limit_=*/ 0,
                        /*always_read_till_end_=*/ false,
                        /*out_row_sources_buf_=*/ nullptr,
                        /*use_average_block_sizes=*/ false,
                        /*apply_virtual_row_conversions=*/ false);
                    auto input_it = merge->getInputs().begin();
                    for (size_t stream = 0; stream < num_streams; ++stream, ++input_it)
                        connect(*scatter_outputs[stream * num_shards + shard], *input_it);
                    processors.push_back(std::move(merge));
                }
                return processors;
            });

            chassert(pipeline.getNumStreams() == num_shards);
            scatter = collector.detachProcessors(static_cast<size_t>(AggregatingStage::Scatter));

            /// Stage 2: streaming in-order aggregation per shard. Keys are disjoint across shards, so each
            /// shard aggregates independently and emits completed key groups as it goes (O(1) memory).
            /// Each per-shard transform produces part of the aggregation step's final output, so they all
            /// feed the step's `dataflow_cache_updater`: without it the aggregation step would report
            /// `output_bytes == 0` and `considerEnablingParallelReplicas` would underestimate the cost of
            /// shipping the aggregated result on later executions. Sharing one updater across the shards is
            /// safe - it samples output chunks under its own mutex - and mirrors both the single-stream
            /// in-order path below (which passes the updater to its `AggregatingInOrderTransform`) and the
            /// multi-stream funnel path (which passes it to every `MergingAggregatedBucketTransform`).
            pipeline.addSimpleTransform([&](const SharedHeader & header)
            {
                /// Keep the total unfinished in-order aggregation batch across all shards within
                /// `aggregation_in_order_max_block_bytes`, as in the ordinary multi-stream path below.
                return std::make_shared<AggregatingInOrderTransform>(
                    header, transform_params,
                    sort_description_for_merging, group_by_sort_description,
                    max_block_size, aggregation_in_order_max_block_bytes / num_shards,
                    limit_hint, limit_hint_prefix_columns, dataflow_cache_updater);
            });
            pipeline.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<FinalizeAggregatedTransform>(header, transform_params);
            });

            aggregating_in_order = collector.detachProcessors(static_cast<size_t>(AggregatingStage::PartialAggregation));
            return;
        }

        if (pipeline.getNumStreams() > 1)
        {
            /** The pipeline is the following:
             *
             * --> AggregatingInOrder                                                  --> MergingAggregatedBucket
             * --> AggregatingInOrder --> FinishAggregatingInOrder --> ResizeProcessor --> MergingAggregatedBucket
             * --> AggregatingInOrder                                                  --> MergingAggregatedBucket
             */

            auto many_data = std::make_shared<ManyAggregatedData>(pipeline.getNumStreams());
            size_t counter = 0;
            pipeline.addSimpleTransform([&](const SharedHeader & header)
            {
                /// We want to merge aggregated data in batches of size
                /// not greater than 'aggregation_in_order_max_block_bytes'.
                /// So, we reduce 'max_bytes' value for aggregation in 'merge_threads' times.
                return std::make_shared<AggregatingInOrderTransform>(
                    header,
                    transform_params,
                    sort_description_for_merging,
                    group_by_sort_description,
                    max_block_size,
                    aggregation_in_order_max_block_bytes / new_merge_threads,
                    many_data,
                    counter++,
                    limit_hint,
                    limit_hint_prefix_columns,
                    /// With `skip_merging` the `MergingAggregatedBucketTransform` below is never created,
                    /// so these transforms are the last producers of this step's output and have to record
                    /// it themselves. Otherwise the merging transform records it, and recording here too
                    /// would count the same rows twice.
                    skip_merging ? dataflow_cache_updater : nullptr);
            });

            if (skip_merging)
            {
                pipeline.addSimpleTransform([&](const SharedHeader & header)
                                            { return std::make_shared<FinalizeAggregatedTransform>(header, transform_params); });
                pipeline.resize(max_threads);
                aggregating_in_order = collector.detachProcessors(static_cast<size_t>(AggregatingStage::PartialAggregation));
                return;
            }

            aggregating_in_order = collector.detachProcessors(static_cast<size_t>(AggregatingStage::PartialAggregation));

            auto transform = std::make_shared<FinishAggregatingInOrderTransform>(
                pipeline.getSharedHeader(),
                pipeline.getNumStreams(),
                transform_params,
                group_by_sort_description,
                max_block_size,
                aggregation_in_order_max_block_bytes,
                limit_hint);

            pipeline.addTransform(std::move(transform));

            /// Do merge of aggregated data in parallel.
            pipeline.resize(new_merge_threads);

            const auto & required_sort_description = memoryBoundMergingWillBeUsed() ? group_by_sort_description : SortDescription{};
            /// When this merge does not sort but the replicas' does, the sample it feeds to the updater is
            /// priced in the replicas' row order all the same - see `setReplicasSendOutputInKeyOrder`,
            /// which `considerEnablingParallelReplicas` sets from the plan the replicas will run.
            pipeline.addSimpleTransform(
                [&](const SharedHeader &)
                { return std::make_shared<MergingAggregatedBucketTransform>(transform_params, required_sort_description, dataflow_cache_updater); });

            if (memoryBoundMergingWillBeUsed())
            {
                pipeline.addTransform(
                    std::make_shared<SortingAggregatedForMemoryBoundMergingTransform>(pipeline.getHeader(), pipeline.getNumStreams()));
            }

            aggregating_sorted = collector.detachProcessors(static_cast<size_t>(AggregatingStage::FinalAggregation));
        }
        else
        {
            pipeline.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<AggregatingInOrderTransform>(
                    header, transform_params,
                    sort_description_for_merging, group_by_sort_description,
                    max_block_size, aggregation_in_order_max_block_bytes,
                    limit_hint,
                    limit_hint_prefix_columns,
                    dataflow_cache_updater);
            });

            pipeline.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<FinalizeAggregatedTransform>(header, transform_params);
            });

            aggregating_in_order = collector.detachProcessors(static_cast<size_t>(AggregatingStage::PartialAggregation));
        }

        return;
    }

    /// An aggregation without keys produces at most one row, so fanning its output out to
    /// multiple streams would only add processors and scheduling overhead to every downstream
    /// step (and to the whole pipeline execution) without any parallelism to gain.
    const size_t streams_after_aggregation = (should_produce_results_in_order_of_bucket_number || params.keys.empty()) ? 1 : max_threads;

    /// If there are several sources, then we perform parallel aggregation. A single source takes this branch
    /// too when the adaptive aggregator engages, because only this branch creates the adaptive session.
    if (pipeline.getNumStreams() > 1 || use_adaptive_aggregator)
    {
        /// Add resize transform to uniformly distribute data between aggregating streams.
        /// But not if we execute aggregation over partitioned data in which case data streams shouldn't be mixed.
        if (!storage_has_evenly_distributed_read && !skip_merging)
            pipeline.resize(pipeline.getNumStreams(), true, settings.min_outstreams_per_resize_after_split);

        auto many_data = std::make_shared<ManyAggregatedData>(pipeline.getNumStreams());
        if (use_adaptive_aggregator)
            many_data->adaptive_session = transform_params->aggregator.createAdaptiveSession(pipeline.getNumStreams());

        /// The shared kept-keys cutoff is needed only when the streams are merged into one result.
        /// With `skip_merging` the streams hold disjoint key sets (data is partitioned by the
        /// grouping key), so the per-stream cutoff is already exact: all rows of a key are in one
        /// stream. The same holds for the sharded and single-stream branches below.
        if (transform_params->params.shared_kept_keys_for_overflow_any && !skip_merging)
        {
            chassert(transform_params->params.max_rows_to_group_by
                && transform_params->params.group_by_overflow_mode == OverflowMode::ANY
                && !transform_params->params.overflow_row);
            many_data->enableSharedKeptKeys();
        }

        size_t counter = 0;
        pipeline.addSimpleTransform(
            [&](const SharedHeader & header)
            {
                return std::make_shared<AggregatingTransform>(
                    header,
                    transform_params,
                    many_data,
                    counter++,
                    new_merge_threads,
                    new_temporary_data_merge_threads,
                    should_produce_results_in_order_of_bucket_number,
                    skip_merging,
                    dataflow_cache_updater,
                    streams_after_aggregation);
            });

        pipeline.resize(streams_after_aggregation, false, settings.min_outstreams_per_resize_after_split);

        aggregating = collector.detachProcessors(static_cast<size_t>(AggregatingStage::PartialAggregation));
    }
    else
    {
        pipeline.addSimpleTransform([&](const SharedHeader & header)
                                    { return std::make_shared<AggregatingTransform>(header, transform_params, dataflow_cache_updater, streams_after_aggregation); });

        pipeline.resize(streams_after_aggregation);

        aggregating = collector.detachProcessors(static_cast<size_t>(AggregatingStage::PartialAggregation));
    }
}

namespace
{

const char * havingPrefilterOpToString(Aggregator::Params::HavingPrefilterOp op)
{
    switch (op)
    {
        case Aggregator::Params::HavingPrefilterOp::Greater: return ">";
        case Aggregator::Params::HavingPrefilterOp::GreaterOrEqual: return ">=";
        case Aggregator::Params::HavingPrefilterOp::Less: return "<";
        case Aggregator::Params::HavingPrefilterOp::LessOrEqual: return "<=";
        case Aggregator::Params::HavingPrefilterOp::Equal: return "=";
        case Aggregator::Params::HavingPrefilterOp::Disabled: return "disabled";
    }
    return "disabled";
}

}

void AggregatingStep::describeActions(FormatSettings & settings) const
{
    const String & prefix = settings.detail_prefix;

    params.explain(settings);

    if (!sort_description_for_merging.empty())
    {
        settings.out << prefix << "Order: ";
        dumpSortDescription(sort_description_for_merging, settings);
        settings.out << '\n';
    }
    if (!uniq_exact_in_order.empty())
    {
        settings.out << prefix << "Uniq exact in order: ";
        dumpSortDescription(uniq_exact_in_order, settings);
        if (uniq_exact_in_order_disjoint_streams)
            settings.out << " (in layers)";
        settings.out << '\n';
    }
    settings.out << prefix << "Skip merging: " << skip_merging << '\n';

    if (params.bucket_top_k)
        settings.out << prefix << "Bucket top-K: " << params.bucket_top_k << (params.bucket_top_k_ascending ? " ascending" : " descending")
                     << '\n';

    if (params.result_bucket_top_k)
        settings.out << prefix << "Bucket top-K by result: " << params.result_bucket_top_k
                     << (params.result_bucket_top_k_direction == -1 ? " descending" : " ascending") << '\n';

    if (params.having_prefilter_op != Aggregator::Params::HavingPrefilterOp::Disabled)
        settings.out << prefix << "HAVING pre-filter: count() " << havingPrefilterOpToString(params.having_prefilter_op) << ' '
                     << params.having_prefilter_threshold << '\n';
}

void AggregatingStep::describeActions(JSONBuilder::JSONMap & map) const
{
    params.explain(map);
    if (!sort_description_for_merging.empty())
        map.add("Order", dumpSortDescription(sort_description_for_merging));
    if (!uniq_exact_in_order.empty())
    {
        map.add("Uniq exact in order", dumpSortDescription(uniq_exact_in_order));
        map.add("Uniq exact in layers", uniq_exact_in_order_disjoint_streams);
    }
    if (params.bucket_top_k)
    {
        auto bucket_top_k_map = std::make_unique<JSONBuilder::JSONMap>();
        bucket_top_k_map->add("Limit", params.bucket_top_k);
        bucket_top_k_map->add("Ascending", params.bucket_top_k_ascending);
        map.add("Bucket Top-K", std::move(bucket_top_k_map));
    }
    if (params.result_bucket_top_k)
    {
        auto result_bucket_top_k_map = std::make_unique<JSONBuilder::JSONMap>();
        result_bucket_top_k_map->add("Limit", params.result_bucket_top_k);
        result_bucket_top_k_map->add("Ascending", params.result_bucket_top_k_direction != -1);
        map.add("Bucket Top-K By Result", std::move(result_bucket_top_k_map));
    }
    if (params.having_prefilter_op != Aggregator::Params::HavingPrefilterOp::Disabled)
    {
        auto having_prefilter_map = std::make_unique<JSONBuilder::JSONMap>();
        having_prefilter_map->add("Operator", havingPrefilterOpToString(params.having_prefilter_op));
        having_prefilter_map->add("Threshold", params.having_prefilter_threshold);
        map.add("HAVING Pre-filter", std::move(having_prefilter_map));
    }
    map.add("Skip merging", skip_merging);
}

void AggregatingStep::describePipeline(FormatSettings & settings) const
{
    if (!aggregating.empty())
    {
        IQueryPlanStep::describePipeline(aggregating, settings);
    }
    else
    {
        /// Processors are printed in reverse order (most downstream first).
        IQueryPlanStep::describePipeline(aggregating_sorted, settings);
        IQueryPlanStep::describePipeline(aggregating_in_order, settings);
        /// Non-empty only for shuffled aggregation-in-order (the scatter + per-shard merge stage).
        IQueryPlanStep::describePipeline(scatter, settings);
    }
}

bool AggregatingStep::canUseProjection() const
{
    /// For now, grouping sets are not supported.
    /// Aggregation in order should be applied after projection optimization if projection is full.
    /// Skip it here just in case.
    return grouping_sets_params.empty() && sort_description_for_merging.empty();
}

void AggregatingStep::requestOnlyMergeForAggregateProjection(const SharedHeader & input_header)
{
    if (!canUseProjection())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot aggregate from projection");

    auto output_header = getOutputHeader();

    /// The projection header may have different types for key columns due to metadata-only ALTERs
    /// (e.g., extending an Enum). We need to adapt the input header to match the expected output types.
    /// See https://github.com/ClickHouse/ClickHouse/issues/56334
    auto adapted_header = std::make_shared<Block>();
    for (const auto & column : *input_header)
    {
        if (output_header->has(column.name))
        {
            /// Use the type from expected output header for columns that exist in output
            const auto & expected_column = output_header->getByName(column.name);
            adapted_header->insert({expected_column.type->createColumn(), expected_column.type, column.name});
        }
        else
        {
            /// Keep original for columns not in output (e.g., intermediate aggregate states)
            adapted_header->insert(column.cloneEmpty());
        }
    }

    input_headers.front() = adapted_header;
    params.only_merge = true;
    updateOutputHeader();
    assertBlocksHaveEqualStructure(*output_header, *getOutputHeader(), "AggregatingStep");
}

std::unique_ptr<AggregatingProjectionStep> AggregatingStep::convertToAggregatingProjection(const SharedHeader & input_header) const
{
    if (!canUseProjection())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot aggregate from projection");

    /// The projection pipeline never runs the adaptive admission and never creates the
    /// adaptive shared state, so the flag it receives must not claim otherwise: it would only
    /// mis-drive the size-hint branch of `initDataVariantsWithSizeHint`.
    auto params_without_adaptive = params;
    params_without_adaptive.enable_adaptive_aggregator = false;

    auto aggregating_projection = std::make_unique<AggregatingProjectionStep>(
        SharedHeaders{input_headers.front(), input_header},
        params_without_adaptive,
        final,
        merge_threads,
        temporary_data_merge_threads
    );

    assertBlocksHaveEqualStructure(*getOutputHeader(), *aggregating_projection->getOutputHeader(), "AggregatingStep");
    return aggregating_projection;
}

void AggregatingStep::updateOutputHeader()
{
    output_header = std::make_shared<const Block>(appendGroupingColumn(params.getHeader(*input_headers.front(), final), params.keys, !grouping_sets_params.empty(), group_by_use_nulls));
}

bool AggregatingStep::memoryBoundMergingWillBeUsed() const
{
    return DB::memoryBoundMergingWillBeUsed(
        should_produce_results_in_order_of_bucket_number, memory_bound_merging_of_aggregation_results_enabled, sort_description_for_merging);
}

AggregatingProjectionStep::AggregatingProjectionStep(
    SharedHeaders input_headers_,
    Aggregator::Params params_,
    bool final_,
    size_t merge_threads_,
    size_t temporary_data_merge_threads_)
    : params(std::move(params_))
    , final(final_)
    , merge_threads(merge_threads_)
    , temporary_data_merge_threads(temporary_data_merge_threads_)
{
    updateInputHeaders(std::move(input_headers_));
}

VectorWithMemoryTracking<size_t> AggregatingProjectionStep::getStepGroups() const
{
    return {
        static_cast<size_t>(AggregatingStep::AggregatingStage::PartialAggregation),
        static_cast<size_t>(AggregatingStep::AggregatingStage::FinalAggregation)
    };
}

String AggregatingProjectionStep::getStepGroupName(size_t group) const
{
    switch (static_cast<AggregatingStep::AggregatingStage>(group))
    {
        case AggregatingStep::AggregatingStage::PartialAggregation: return "partial aggregation";
        case AggregatingStep::AggregatingStage::FinalAggregation: return "final aggregation";
        case AggregatingStep::AggregatingStage::Scatter: break;
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown AggregatingProjectionStep group {}", group);
}

StepAnalyzer AggregatingProjectionStep::makeAnalyzer() const
{
    StepAnalyzer analyzer = IQueryPlanStep::makeAnalyzer();
    analyzer.reporter = aggregationAnalysisReport;
    return analyzer;
}

void AggregatingProjectionStep::updateOutputHeader()
{
    if (input_headers.size() != 2)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "AggregatingProjectionStep is expected to have two input streams, got {}",
            input_headers.size());

    auto normal_parts_header = params.getHeader(*input_headers.front(), final);
    params.only_merge = true;
    auto projection_parts_header = params.getHeader(*input_headers.back(), final);
    params.only_merge = false;

    assertBlocksHaveEqualStructure(normal_parts_header, projection_parts_header, "AggregatingProjectionStep");
    output_header = std::make_shared<const Block>(std::move(normal_parts_header));
}

QueryPipelineBuilderPtr AggregatingProjectionStep::updatePipeline(
    QueryPipelineBuilders pipelines,
    const BuildQueryPipelineSettings & settings)
{
    size_t new_merge_threads = merge_threads;
    size_t new_temporary_data_merge_threads = temporary_data_merge_threads;
    updateThreadsValues(new_merge_threads, new_temporary_data_merge_threads, params, settings);

    auto & normal_parts_pipeline = pipelines.front();
    auto & projection_parts_pipeline = pipelines.back();

    /// Here we create shared ManyAggregatedData for both projection and ordinary data.
    /// For ordinary data, AggregatedData is filled in a usual way.
    /// For projection data, AggregatedData is filled by merging aggregation states.
    /// When all AggregatedData is filled, we merge aggregation states together in a usual way.
    /// Pipeline will look like:
    /// ReadFromProjection   -> Aggregating (only merge states) ->
    /// ReadFromProjection   -> Aggregating (only merge states) ->
    /// ...                                                     -> Resize -> ConvertingAggregatedToChunks
    /// ReadFromOrdinaryPart -> Aggregating (usual)             ->           (added by last Aggregating)
    /// ReadFromOrdinaryPart -> Aggregating (usual)             ->
    /// ...
    auto many_data = std::make_shared<ManyAggregatedData>(normal_parts_pipeline->getNumStreams() + projection_parts_pipeline->getNumStreams());
    size_t counter = 0;

    /// See the comment in `AggregatingStep::transformPipeline`: all the streams here are merged
    /// into one result, so the kept-keys cutoff must be shared between them (both the streams
    /// aggregating the raw parts and the streams merging the pre-aggregated projection parts),
    /// and both aggregators must arbitrate spilling through one shared control.
    if (params.shared_kept_keys_for_overflow_any)
    {
        params.shared_kept_keys_control = std::make_shared<Aggregator::Params::SharedKeptKeysControl>();
        many_data->enableSharedKeptKeys();
    }

    params.spill_keeps_single_level = spillKeepsSingleLevel(params, final);

    AggregatorListPtr aggregator_list_ptr = std::make_shared<AggregatorList>();

    /// TODO apply optimize_aggregation_in_order here somehow
    auto build_aggregate_pipeline = [&](QueryPipelineBuilder & pipeline, bool projection)
    {
        auto params_copy = params;
        if (projection)
            params_copy.only_merge = true;

        AggregatingTransformParamsPtr transform_params = std::make_shared<AggregatingTransformParams>(
            pipeline.getHeader(), std::move(params_copy), aggregator_list_ptr, final);

        pipeline.resize(pipeline.getNumStreams(), true);

        pipeline.addSimpleTransform([&](const SharedHeader & header)
        {
            return std::make_shared<AggregatingTransform>(
                header, transform_params, many_data, counter++, new_merge_threads, new_temporary_data_merge_threads);
        });
    };

    build_aggregate_pipeline(*normal_parts_pipeline, false);
    build_aggregate_pipeline(*projection_parts_pipeline, true);

    auto pipeline = std::make_unique<QueryPipelineBuilder>();

    for (auto & cur_pipeline : pipelines)
        assertBlocksHaveEqualStructure(cur_pipeline->getHeader(), *getOutputHeader(), "AggregatingProjectionStep");

    *pipeline = QueryPipelineBuilder::unitePipelines(std::move(pipelines), 0, &processors);
    pipeline->resize(1);
    return pipeline;
}


void AggregatingStep::serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const
{
    settings[QueryPlanSerializationSetting::max_block_size] = max_block_size;
    settings[QueryPlanSerializationSetting::aggregation_in_order_max_block_bytes] = aggregation_in_order_max_block_bytes;

    settings[QueryPlanSerializationSetting::aggregation_sort_result_by_bucket_number] = should_produce_results_in_order_of_bucket_number;
    settings[QueryPlanSerializationSetting::aggregation_in_order_memory_bound_merging] = memory_bound_merging_of_aggregation_results_enabled;

    /// The kept-keys cutoff (`shared_kept_keys_for_overflow_any`) is not serialized. Serialize
    /// the plan without the derived `max_rows_to_group_by` so that a deserialized plan falls back
    /// to the exact, unoptimized aggregation instead of the per-stream cutoff, which would be
    /// unsound with aggregate functions in the projection.
    settings[QueryPlanSerializationSetting::max_rows_to_group_by]
        = params.shared_kept_keys_for_overflow_any ? 0 : params.max_rows_to_group_by;
    settings[QueryPlanSerializationSetting::group_by_overflow_mode] = params.group_by_overflow_mode;

    settings[QueryPlanSerializationSetting::group_by_two_level_threshold] = params.group_by_two_level_threshold;
    settings[QueryPlanSerializationSetting::group_by_two_level_threshold_bytes] = params.group_by_two_level_threshold_bytes;

    settings[QueryPlanSerializationSetting::max_bytes_before_external_group_by] = params.max_bytes_before_external_group_by;
    settings[QueryPlanSerializationSetting::empty_result_for_aggregation_by_empty_set] = params.empty_result_for_aggregation_by_empty_set;

    settings[QueryPlanSerializationSetting::min_free_disk_space_for_temporary_data] = params.min_free_disk_space;

    settings[QueryPlanSerializationSetting::compile_aggregate_expressions] = params.compile_aggregate_expressions;
    settings[QueryPlanSerializationSetting::min_count_to_compile_aggregate_expression] = params.min_count_to_compile_aggregate_expression;

    settings[QueryPlanSerializationSetting::enable_software_prefetch_in_aggregation] = params.enable_prefetch;
    settings[QueryPlanSerializationSetting::optimize_group_by_constant_keys] = params.optimize_group_by_constant_keys;
    settings[QueryPlanSerializationSetting::min_hit_rate_to_use_consecutive_keys_optimization] = params.min_hit_rate_to_use_consecutive_keys_optimization;

    settings[QueryPlanSerializationSetting::collect_hash_table_stats_during_aggregation] = params.stats_collecting_params.isCollectionAndUseEnabled();
    settings[QueryPlanSerializationSetting::max_entries_for_hash_table_stats] = params.stats_collecting_params.max_entries_for_hash_table_stats;
    settings[QueryPlanSerializationSetting::max_size_to_preallocate_for_aggregation] = params.stats_collecting_params.max_size_to_preallocate;

    settings[QueryPlanSerializationSetting::enable_producing_buckets_out_of_order_in_aggregation] = params.enable_producing_buckets_out_of_order_in_aggregation;
    settings[QueryPlanSerializationSetting::enable_parallel_single_level_merge] = params.enable_parallel_single_level_merge;

    /// Before version 21 a reader of `QueryPlanSerializationSettings` threw on an unknown name, so these names
    /// went on the wire only towards a peer whose version knows them; see the comment below on the packed-string-keys setting.
    /// A peer that predates them has no adaptive aggregator at all, so leaving them out is also the correct
    /// behaviour and not merely the safe one: the receiver then runs the ordinary aggregation, which is what
    /// it would do with the setting off. The result is identical either way - the adaptive path is exact.
    if (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ADAPTIVE_AGGREGATOR)
    {
        settings[QueryPlanSerializationSetting::enable_adaptive_aggregator] = params.enable_adaptive_aggregator;
        settings[QueryPlanSerializationSetting::adaptive_aggregator_freeze_threshold] = params.adaptive_aggregator_freeze_threshold;
        settings[QueryPlanSerializationSetting::adaptive_aggregator_freeze_threshold_bytes]
            = params.adaptive_aggregator_freeze_threshold_bytes;
    }

    /// The same for a name of a later version. A peer that predates it thaws as it always did, and a thaw changes
    /// only the speed and the memory of the aggregation, not its result.
    if (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ADAPTIVE_AGGREGATOR_DISABLE_THAW)
        settings[QueryPlanSerializationSetting::adaptive_aggregator_disable_thaw] = params.adaptive_aggregator_disable_thaw;

    /// The same for a name of a later version. A peer that predates it merges as it always did, and the
    /// choice changes only the speed and the memory of the merge, not its result.
    if (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_PARALLEL_SINGLE_LEVEL_MERGE_BY_INDEX)
        settings[QueryPlanSerializationSetting::enable_parallel_single_level_merge_by_index]
            = params.enable_parallel_single_level_merge_by_index;

    /// The same for a name of a later version. A peer that predates it stages every missed row, which changes
    /// only the speed and the memory of the aggregation.
    if (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ADAPTIVE_AGGREGATOR_COMBINE_ARG_MIN_MAX)
        settings[QueryPlanSerializationSetting::adaptive_aggregator_combine_arg_min_max]
            = params.adaptive_aggregator_combine_arg_min_max;

    /// A peer predating the name keeps its own two-level decision: writing an unknown name would make it throw
    /// while reading the step settings (before version 21 the reader threw on an unknown name), which would break every distributed `GROUP BY` of a query that
    /// sets `use_aggregation_memory_tracker` or a `compatibility` below the release that fixes the regression.
    if (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_MEMORY_TRACKER)
        settings[QueryPlanSerializationSetting::use_aggregation_memory_tracker] = params.use_aggregation_memory_tracker;

    if (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_MIN_BYTES_BEFORE_EXTERNAL_GROUP_BY)
        settings[QueryPlanSerializationSetting::min_bytes_before_external_group_by] = params.min_bytes_before_external_group_by;

    /// The `String` values inside the keys are serialized in memory without a zero byte at the end. A peer that still
    /// has the `serialize_string_in_memory_with_zero_byte` setting takes the layout from this name, and the plan
    /// default of the name is `true`: the layout with the byte. So `false` is written for every peer, and such a peer
    /// numbers the two-level buckets the way this server does.
    settings[QueryPlanSerializationSetting::serialize_string_in_memory_with_zero_byte] = false;

    /// A peer whose query-plan serialization version knows the name (this `version` is already the minimum of ours
    /// and the peer's) receives the value whenever the legacy method is requested, so the setting always takes
    /// effect on remote aggregation under `serialize_query_plan = 1`.
    ///
    /// Towards an older peer the name is written only when the legacy method is requested *and* this step can
    /// actually choose the single-`String` method *and* the plan can go two-level.
    /// Before version 21 the reader of `QueryPlanSerializationSettings` threw on a name it did not know, so
    /// writing this one whenever the session setting is off would make plans for `count()` or `GROUP BY UInt64` - where the setting cannot change anything -
    /// unreadable by a peer that predates it. Leaving it out keeps the receiver at the default (the packed method),
    /// and a peer too old to know the name fails closed on an explicit `false` instead of silently aggregating with
    /// the other method.
    ///
    /// Failing closed is deliberate, and it is *not* made redundant by the two-level fence in
    /// `MultiplexedConnections::sendQuery` / `HedgedConnections::sendQuery`. Those zero
    /// `group_by_two_level_threshold` / `group_by_two_level_threshold_bytes` in the `Settings` sent alongside the
    /// query, but a deserialized `AggregatingStep` takes both thresholds from the plan's own
    /// `QueryPlanSerializationSettings` (see `deserialize` below), which were written here from the initiator's
    /// unmodified `params`. So under `serialize_query_plan = 1` the fence does not reach the remote aggregation: a
    /// peer that silently used the other method could still go two-level, and two-level bucket numbering differs
    /// between the two methods, which corrupts memory-efficient distributed merging. The exception is the only safe
    /// outcome for that combination.
    ///
    /// When both serialized two-level thresholds are `0`, however, the mismatch cannot be observed, so towards an
    /// old peer the name is left off the wire and the peer may run the plan with its default method. The receiver
    /// takes both thresholds from the very settings written above, and with both at `0` every path to a two-level
    /// state is closed:
    /// `worthConvertToTwoLevel` is false for any size (also in the size-hint path of `initDataVariantsWithSizeHint`),
    /// the external-group-by spill in `Aggregator::executeOnBlock` additionally requires `worth_convert_to_two_level`,
    /// and the conversion in `Aggregator::mergeVariants` fires only when some variant is two-level already. The step
    /// then only ever produces single-level blocks (`bucket_num = -1`), whose rows and serialized aggregate states do
    /// not depend on the hash-table method, and every consumer merges them as a plain set-union by key.
    if (!params.enable_packed_string_keys
        && (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_PACKED_STRING_KEYS_SETTING
            || ((params.group_by_two_level_threshold != 0 || params.group_by_two_level_threshold_bytes != 0)
                && aggregationCanUsePackedStringKeys(*input_headers.front(), params.keys, grouping_sets_params))))
        settings[QueryPlanSerializationSetting::enable_packed_string_keys_in_aggregation] = false;

    /// The plan default of `enable_fixed_and_packed_string_keys_in_aggregation` is `false`: the
    /// serialized method, which an initiator predating the setting uses for these keys. So a peer that
    /// knows the name receives `true` whenever this step can choose the method, and aggregates as the
    /// initiator does.
    ///
    /// A peer that predates the name always uses the serialized method for these keys, and its two-level
    /// bucket numbering differs, so it must reject the plan instead of corrupting the distributed merge. A
    /// peer below the setting's version throws on any unknown name. As with the packed-string-keys setting
    /// above, it gets the name only when the plan can go two-level: with both thresholds at `0`, its
    /// single-level blocks merge as a plain union by key, so the name stays off the wire. A peer at the
    /// setting's version that does not know the name yet gets it whenever this step can choose the method,
    /// and throws too, because the setting is `IMPORTANT`.
    if (params.enable_fixed_and_packed_string_keys
        && (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FIXED_AND_PACKED_STRING_KEYS_SETTING
            || params.group_by_two_level_threshold != 0 || params.group_by_two_level_threshold_bytes != 0)
        && aggregationCanUseFixedAndPackedStringKeys(*input_headers.front(), params.keys, grouping_sets_params))
        settings[QueryPlanSerializationSetting::enable_fixed_and_packed_string_keys_in_aggregation] = true;
}

void AggregatingStep::serialize(Serialization & ctx) const
{
    /// Flags encode boolean properties that affect the data format or plan structure.
    /// Bit layout: 1=final, 2=overflow_row, 4=group_by_use_nulls, 8=grouping_sets,
    ///             16=stats_key, 32=in_order_aggregation, 64=explicit_sorting_required,
    ///             128=only_merge.
    UInt8 flags = 0;
    if (final && !ctx.for_cache_key)
        flags |= 1;
    if (params.overflow_row)
        flags |= 2;
    if (group_by_use_nulls)
        flags |= 4;
    if (!grouping_sets_params.empty())
        flags |= 8;
    if (params.stats_collecting_params.isCollectionAndUseEnabled())
        flags |= 16;
    if (!sort_description_for_merging.empty())
        flags |= 32;
    if (explicit_sorting_required_for_aggregation_in_order)
        flags |= 64;
    /// `only_merge` participates in the cache key because it changes how the input columns are
    /// interpreted (state columns vs argument columns). Unlike `final`, stripping it is not
    /// needed for the parallel-replicas hash matching: that path never builds a merge-only
    /// `AggregatingStep`.
    if (params.only_merge)
        flags |= 128;

    /// The in-order aggregation payload exists only since query plan serialization version 2.
    /// Throw rather than send bytes the other side would misread (deserialize checks the same).
    if ((flags & (32 | 64)) && ctx.version < 2)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "In-order aggregation in a distributed plan requires query plan serialization "
            "version >= 2; all nodes must run the same version");

    /// The `only_merge` flag exists only since query plan serialization version 11. Throw rather
    /// than send a bit the other side would ignore, failing at runtime instead (deserialize checks
    /// the same). Distributed task fragments are always serialized at the current version
    /// (`serializeQueryPlan` in `DistributedPlanExecutor.cpp`), so this gate cannot fire there -
    /// an older worker instead rejects the stream's leading version before reaching this step. The
    /// client-to-server transport negotiates `min(peer, current)` (`Connection::sendQueryPlan` ->
    /// `QueryPlan::serialize`), so an older server IS reachable through this gate.
    if ((flags & 128) && ctx.version < DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ONLY_MERGE_AGGREGATION)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Merge-only aggregation in a distributed plan requires query plan serialization "
            "version >= {}, but the plan is serialized at version {}; "
            "`cascades_aggregation_pushdown = 0` avoids producing this plan shape (on a mixed-version "
            "distributed cluster the plan version itself must also be supported by all workers)",
            DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ONLY_MERGE_AGGREGATION, ctx.version);

    writeIntBinary(flags, ctx.out);

    if (!sort_description_for_merging.empty())
    {
        serializeSortDescription(sort_description_for_merging, ctx.out, ctx.version, ctx.for_cache_key, ctx.input_header);
        serializeSortDescription(group_by_sort_description, ctx.out, ctx.version, ctx.for_cache_key, ctx.input_header);
    }

    writeVarUInt(params.keys.size(), ctx.out);
    for (const auto & key : params.keys)
        ctx.writeColumnName(key);

    if (!grouping_sets_params.empty())
    {
        writeVarUInt(grouping_sets_params.size(), ctx.out);
        for (const auto & grouping_set : grouping_sets_params)
        {
            /// Only used keys are needed.
            writeVarUInt(grouping_set.used_keys.size(), ctx.out);
            for (const auto & used_key : grouping_set.used_keys)
                ctx.writeColumnName(used_key);
        }
    }

    serializeAggregateDescriptions(params.aggregates, ctx.out, ctx.for_cache_key, ctx.input_header);

    if (params.stats_collecting_params.isCollectionAndUseEnabled() && !ctx.for_cache_key)
        writeIntBinary(params.stats_collecting_params.key, ctx.out);

    /// Step version 1 appends the `GROUP BY` top-K parameters. Towards a peer that reads version 0
    /// they are omitted, not rejected: the peer aggregates without the heap and returns partial states
    /// for all its groups, which the initiator's merge, sort and limit handle correctly - the safe direction.
    if (ctx.step_version < 1)
        return;

    writeBinary(params.top_k.has_value(), ctx.out);
    if (params.top_k)
    {
        const auto & top_k = *params.top_k;
        writeVarUInt(top_k.k, ctx.out);
        writeVarUInt(top_k.key_columns, ctx.out);
        writeVarUInt(top_k.observation_rows, ctx.out);
        writeVarUInt(top_k.directions.size(), ctx.out);
        for (size_t i = 0; i < top_k.directions.size(); ++i)
        {
            writeIntBinary(static_cast<Int8>(top_k.directions[i]), ctx.out);
            writeIntBinary(static_cast<Int8>(top_k.nulls_directions[i]), ctx.out);
        }
    }
}

QueryPlanStepPtr AggregatingStep::deserialize(Deserialization & ctx)
{
    if (ctx.input_headers.size() != 1)
        throw Exception(ErrorCodes::INCORRECT_DATA, "AggregatingStep must have one input stream");

    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);

    bool final = bool(flags & 1);
    bool overflow_row = bool(flags & 2);
    bool group_by_use_nulls = bool(flags & 4);
    bool has_grouping_sets = bool(flags & 8);
    bool has_stats_key = bool(flags & 16);
    bool has_in_order = bool(flags & 32);
    bool explicit_sorting_required = bool(flags & 64);
    bool only_merge = bool(flags & 128);

    /// The in-order aggregation payload exists only since query plan serialization version 2;
    /// on an older stream these bits are garbage, so reject them (serialize checks the same).
    if ((has_in_order || explicit_sorting_required) && ctx.version < 2)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "In-order aggregation flags in a version {} query plan stream; they require version >= 2",
            ctx.version);

    /// The `only_merge` flag exists only since query plan serialization version 11; on an older
    /// stream the bit is garbage, so reject it (serialize checks the same).
    if (only_merge && ctx.version < DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ONLY_MERGE_AGGREGATION)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The merge-only aggregation flag in a version {} query plan stream; it requires version >= {}",
            ctx.version, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ONLY_MERGE_AGGREGATION);

    /// Aggregation in order never emits the `is_overflows` chunk that carries the overflow row, so the
    /// two are mutually exclusive. A peer's plan is not planned here, so reject rather than execute it.
    if (overflow_row && has_in_order)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "A query plan stream with both aggregation in order and the aggregation overflow row");

    SortDescription sort_description_for_merging;
    SortDescription group_by_sort_description;
    if (has_in_order)
    {
        deserializeSortDescription(sort_description_for_merging, ctx.in, ctx.version, ctx.max_type_complexity);
        deserializeSortDescription(group_by_sort_description, ctx.in, ctx.version, ctx.max_type_complexity);
    }

    UInt64 num_keys = 0;
    readVarUInt(num_keys, ctx.in);
    Names keys(num_keys);
    for (auto & key : keys)
        readStringBinary(key, ctx.in);

    GroupingSetsParamsList grouping_sets_params;
    if (has_grouping_sets)
    {
        UInt64 num_groups = 0;
        readVarUInt(num_groups, ctx.in);
        for (size_t group_num = 0; group_num < num_groups; ++group_num)
        {
            auto & grouping_set = grouping_sets_params.emplace_back();
            UInt64 num_used_keys = 0;
            readVarUInt(num_used_keys, ctx.in);
            grouping_set.used_keys.resize(num_used_keys);
            NameSet used_keys_set;
            for (auto & used_key : grouping_set.used_keys)
            {
                readStringBinary(used_key, ctx.in);
                used_keys_set.insert(used_key);
            }
            if (num_keys > num_used_keys)
                grouping_set.missing_keys.reserve(num_keys - num_used_keys);
            for (const auto & key : keys)
                if (!used_keys_set.contains(key))
                    grouping_set.missing_keys.push_back(key);
        }
    }

    AggregateDescriptions aggregates;
    deserializeAggregateDescriptions(aggregates, ctx.in, ctx.max_type_complexity);
    const auto & input_header = *ctx.input_headers.front();
    if (only_merge)
    {
        /// The step merges the states only for an aggregate projection, which is never combined with grouping sets
        /// (see `canUseProjection`), and the per-set aggregation would not see the layout checked below.
        if (has_grouping_sets)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The merge-only aggregation with grouping sets in a serialized query plan");
        /// `AggregatingInOrderTransform` addresses the whole input with a mask built for the keys and the states only.
        checkDeserializedMergeOnlyInput(keys, aggregates, input_header);
    }
    else
    {
        checkDeserializedAggregateOutputNames(keys, aggregates);
        checkDeserializedAggregateArguments(aggregates, input_header);
    }

    /// `AggregatingInOrderTransform` takes the first columns of `group_by_sort_description` as the ones the input
    /// is sorted by and looks them up among the keys of its output, and `less` compares the key columns at those positions.
    if (sort_description_for_merging.size() > group_by_sort_description.size())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The sort description for merging of a deserialized in-order aggregation has {} columns, "
            "more than the {} columns of the `GROUP BY` sort description",
            sort_description_for_merging.size(), group_by_sort_description.size());
    for (size_t i = 0; i < sort_description_for_merging.size(); ++i)
        if (sort_description_for_merging[i] != group_by_sort_description[i])
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The sort description for merging of a deserialized in-order aggregation is not a prefix of "
                "the `GROUP BY` sort description: {} at position {} instead of {}",
                sort_description_for_merging[i].column_name, i, group_by_sort_description[i].column_name);
    if (!group_by_sort_description.empty())
    {
        NameSet key_names(keys.begin(), keys.end());
        for (const auto & column : group_by_sort_description)
            if (!key_names.contains(column.column_name))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The `GROUP BY` sort description of a deserialized in-order aggregation refers to {}, which is not a key",
                    column.column_name);
    }

    UInt64 stats_key = 0;
    if (has_stats_key)
        readIntBinary(stats_key, ctx.in);

    bool has_top_k = false;
    if (ctx.step_version >= 1)
        readBinary(has_top_k, ctx.in);

    std::optional<Aggregator::Params::TopKParams> top_k;
    if (has_top_k)
    {
        auto & value = top_k.emplace();
        readVarUInt(value.k, ctx.in);
        readVarUInt(value.key_columns, ctx.in);
        readVarUInt(value.observation_rows, ctx.in);

        UInt64 num_directions = 0;
        readVarUInt(num_directions, ctx.in);

        if (value.k == 0 || value.k > Aggregator::Params::TopKParams::max_k
            || value.key_columns == 0 || value.key_columns > num_keys
            || num_directions != value.key_columns)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Invalid top-K parameters in a serialized query plan: k = {}, key_columns = {}, "
                "directions = {}, keys = {}",
                value.k, value.key_columns, num_directions, num_keys);

        value.directions.resize(num_directions);
        value.nulls_directions.resize(num_directions);
        for (size_t i = 0; i < num_directions; ++i)
        {
            Int8 direction = 0;
            Int8 nulls_direction = 0;
            readIntBinary(direction, ctx.in);
            readIntBinary(nulls_direction, ctx.in);
            if ((direction != 1 && direction != -1) || (nulls_direction != 1 && nulls_direction != -1))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Invalid top-K sort direction in a serialized query plan: {} (nulls: {})",
                    direction, nulls_direction);
            value.directions[i] = direction;
            value.nulls_directions[i] = nulls_direction;
        }
    }

    /// AggregatingInOrderTransform cannot run the top-K heap.
    if (top_k && has_in_order)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Top-K parameters on an in-order aggregation in a serialized query plan");
    /// The aggregation of a grouping set gets only that set's keys, fewer than `key_columns` may count.
    if (top_k && has_grouping_sets)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Top-K parameters on a grouping-sets aggregation in a serialized query plan");

    StatsCollectingParams stats_collecting_params(
        stats_key,
        ctx.settings[QueryPlanSerializationSetting::collect_hash_table_stats_during_aggregation],
        ctx.settings[QueryPlanSerializationSetting::max_entries_for_hash_table_stats],
        ctx.settings[QueryPlanSerializationSetting::max_size_to_preallocate_for_aggregation]);

    size_t group_by_two_level_threshold = ctx.settings[QueryPlanSerializationSetting::group_by_two_level_threshold];
    size_t group_by_two_level_threshold_bytes = ctx.settings[QueryPlanSerializationSetting::group_by_two_level_threshold_bytes];

    /// A plan with `serialize_string_in_memory_with_zero_byte` on comes from an initiator that serializes the `String`
    /// values inside the keys with a zero byte at the end, which this server does not do anymore. The hash of a
    /// serialized key numbers the two-level buckets, so this server would number them differently from the initiator.
    /// With both thresholds at `0` the step produces only single-level blocks (see `serializeSettings`), and the
    /// server that merges them splits them into buckets itself.
    if (ctx.settings[QueryPlanSerializationSetting::serialize_string_in_memory_with_zero_byte]
        && aggregationCanUseSerializedKeys(input_header, keys, grouping_sets_params))
    {
        group_by_two_level_threshold = 0;
        group_by_two_level_threshold_bytes = 0;
    }

    Aggregator::Params params{
        keys,
        aggregates,
        overflow_row,
        ctx.settings[QueryPlanSerializationSetting::max_rows_to_group_by],
        ctx.settings[QueryPlanSerializationSetting::group_by_overflow_mode],
        group_by_two_level_threshold,
        group_by_two_level_threshold_bytes,
        ctx.settings[QueryPlanSerializationSetting::max_bytes_before_external_group_by],
        ctx.version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_MIN_BYTES_BEFORE_EXTERNAL_GROUP_BY
            ? size_t(ctx.settings[QueryPlanSerializationSetting::min_bytes_before_external_group_by])
            : size_t(ctx.context->getSettingsRef()[Setting::min_bytes_before_external_group_by]),
        ctx.settings[QueryPlanSerializationSetting::empty_result_for_aggregation_by_empty_set],
        Context::getGlobalContextInstance()->getTempDataOnDisk(),
        0, //settings[QueryPlanSerializationSetting::max_threads],
        ctx.settings[QueryPlanSerializationSetting::min_free_disk_space_for_temporary_data],
        ctx.settings[QueryPlanSerializationSetting::compile_aggregate_expressions],
        ctx.settings[QueryPlanSerializationSetting::min_count_to_compile_aggregate_expression],
        ctx.settings[QueryPlanSerializationSetting::max_block_size],
        ctx.settings[QueryPlanSerializationSetting::enable_software_prefetch_in_aggregation],
        only_merge,
        ctx.settings[QueryPlanSerializationSetting::optimize_group_by_constant_keys],
        ctx.settings[QueryPlanSerializationSetting::min_hit_rate_to_use_consecutive_keys_optimization],
        stats_collecting_params,
        ctx.settings[QueryPlanSerializationSetting::enable_producing_buckets_out_of_order_in_aggregation],
        ctx.settings[QueryPlanSerializationSetting::enable_parallel_single_level_merge],
        ctx.settings[QueryPlanSerializationSetting::enable_parallel_single_level_merge_by_index],
        ctx.settings[QueryPlanSerializationSetting::enable_packed_string_keys_in_aggregation],
        ctx.settings[QueryPlanSerializationSetting::enable_fixed_and_packed_string_keys_in_aggregation],
        ctx.settings[QueryPlanSerializationSetting::enable_adaptive_aggregator],
        ctx.settings[QueryPlanSerializationSetting::adaptive_aggregator_freeze_threshold],
        ctx.settings[QueryPlanSerializationSetting::adaptive_aggregator_freeze_threshold_bytes],
        ctx.settings[QueryPlanSerializationSetting::adaptive_aggregator_disable_thaw],
        ctx.settings[QueryPlanSerializationSetting::adaptive_aggregator_combine_arg_min_max],
        ctx.version >=DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_MEMORY_TRACKER
            ? bool(ctx.settings[QueryPlanSerializationSetting::use_aggregation_memory_tracker])
            : bool(ctx.context->getSettingsRef()[Setting::use_aggregation_memory_tracker])};

    params.top_k = std::move(top_k);

    auto aggregating_step = std::make_unique<AggregatingStep>(
        ctx.input_headers.front(),
        std::move(params),
        std::move(grouping_sets_params),
        final,
        ctx.settings[QueryPlanSerializationSetting::max_block_size],
        ctx.settings[QueryPlanSerializationSetting::aggregation_in_order_max_block_bytes],
        0, //merge_threads,
        0, //temporary_data_merge_threads,
        false, // storage_has_evenly_distributed_read, TODO: later
        group_by_use_nulls,
        std::move(sort_description_for_merging),
        std::move(group_by_sort_description),
        ctx.settings[QueryPlanSerializationSetting::aggregation_sort_result_by_bucket_number],
        ctx.settings[QueryPlanSerializationSetting::aggregation_in_order_memory_bound_merging],
        explicit_sorting_required);

    return aggregating_step;
}

QueryPlanStepPtr AggregatingStep::clone() const
{
    auto step = std::make_unique<AggregatingStep>(
        input_headers.front(),
        params,
        grouping_sets_params,
        final,
        max_block_size,
        aggregation_in_order_max_block_bytes,
        merge_threads,
        temporary_data_merge_threads,
        storage_has_evenly_distributed_read,
        group_by_use_nulls,
        sort_description_for_merging,
        group_by_sort_description,
        should_produce_results_in_order_of_bucket_number,
        memory_bound_merging_of_aggregation_results_enabled,
        explicit_sorting_required_for_aggregation_in_order
    );
    step->uniq_exact_in_order = uniq_exact_in_order;
    step->uniq_exact_in_order_layer_prefix = uniq_exact_in_order_layer_prefix;
    step->uniq_exact_in_order_disjoint_streams = uniq_exact_in_order_disjoint_streams;
    step->order_decided_before_projections = order_decided_before_projections;
    return step;
}

void AggregatingStep::setFinal(bool new_value)
{
    if (new_value == final)
        return;

    final = new_value;
    /// A partial aggregation has no final conversion to run the bucket-local Top-K in, and the adaptive merge prunes by
    /// the counts that conversion produces.
    if (!final)
    {
        params.bucket_top_k = 0;
        params.result_bucket_top_k = 0;
    }

    /// Output header is different for partial and final result, so it needs to be updated when we switch between them.
    updateOutputHeader();
}

void AggregatingStep::rebaseOntoInput(const SharedHeader & new_input_header, Names new_keys)
{
    /// The sort descriptions are not rebased and could name dropped keys; the only caller
    /// (`AggregationPushdown`) rejects in-order aggregation in `checkPattern`.
    chassert(sort_description_for_merging.empty() && group_by_sort_description.empty()
        && !explicit_sorting_required_for_aggregation_in_order);
    params.keys = std::move(new_keys);
    params.keys_size = params.keys.size();
    updateInputHeader(new_input_header);
}

void registerAggregatingStep(QueryPlanStepRegistry & registry);
void registerAggregatingStep(QueryPlanStepRegistry & registry)
{
    /// Version 1 carries the `GROUP BY` top-K parameters.
    registry.registerStep(
        "Aggregating",
        AggregatingStep::deserialize,
        {{0, 0}, {1, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_GROUP_BY_TOP_K}});
}


}
