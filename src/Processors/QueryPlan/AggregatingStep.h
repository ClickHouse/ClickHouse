#pragma once

#include <Core/Block.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block_fwd.h>
#include <Interpreters/Aggregator.h>
#include <Processors/QueryPlan/AggregationDescription.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <QueryPipeline/SizeLimits.h>
#include <Storages/SelectQueryInfo.h>

namespace DB
{

class RadixUniqExactGroupState;
using RadixUniqExactGroupStatePtr = std::shared_ptr<RadixUniqExactGroupState>;

struct AggregatingTransformParams;
using AggregatingTransformParamsPtr = std::shared_ptr<AggregatingTransformParams>;

Block appendGroupingSetColumn(Block header);
/// The first `keys_size` columns of `aggregated_header` are the keys.
Block generateOutputHeader(const Block & aggregated_header, size_t keys_size, bool use_nulls);

/// Whether an aggregation over `keys` - or, when `grouping_sets_params` is not empty, over any of its grouping sets -
/// can dispatch to the methods of fixed-width keys and one `String` key (see
/// `AggregatedDataVariants::isKeysAndPackedString`), i.e. whether `enable_fixed_and_packed_string_keys_in_aggregation`
/// can affect the aggregation. See `Aggregator::Params::enable_fixed_and_packed_string_keys`.
bool aggregationCanUseFixedAndPackedStringKeys(
    const Block & header, const Names & keys, const GroupingSetsParamsList & grouping_sets_params);

/// The same with a nullable key: whether `AggregationHashVersion` can affect it.
bool aggregationCanUseFixedAndPackedStringKeysWithNullableKey(
    const Block & header, const Names & keys, const GroupingSetsParamsList & grouping_sets_params);

/// The same for the serialized methods (see `AggregatedDataVariants::isSerialized`), whose key is the concatenation
/// of the values serialized by `IColumn::serializeValueIntoArena`. The methods of fixed-width keys and one `String`
/// key count as well, because the aggregation takes a serialized method instead of them when
/// `enable_fixed_and_packed_string_keys_in_aggregation` is off.
bool aggregationCanUseSerializedKeys(const Block & header, const Names & keys, const GroupingSetsParamsList & grouping_sets_params);

/// Whether `dag` forwards the column `name` unchanged (possibly through aliases). Guards the GROUP BY top-K
/// optimization: the heap ranks the aggregation keys, so every expression between the aggregation and the sort
/// must hand the sorted key through untouched. If such an expression computed a new value and published it under
/// the key's name, the sort would order by something the heap never ranked and pruning could drop real winners.
bool isSortKeyPassThrough(const ActionsDAG & dag, const String & name);

class AggregatingProjectionStep;

/// Aggregation. See AggregatingTransform.
class AggregatingStep : public ITransformingStep
{
public:

    enum class AggregatingStage : size_t
    {
        PartialAggregation = 0,
        FinalAggregation = 1,
    };

    AggregatingStep(
        AggregationDescription description_,
        AggregationSettings aggregation_settings_,
        size_t aggregation_in_order_max_block_bytes_,
        size_t merge_threads_,
        size_t temporary_data_merge_threads_,
        bool storage_has_evenly_distributed_read_,
        const SortDescription & sort_description_for_merging,
        const SortDescription & group_by_sort_description,
        bool should_produce_results_in_order_of_bucket_number_,
        bool memory_bound_merging_of_aggregation_results_enabled_,
        bool explicit_sorting_required_for_aggregation_in_order_,
        AggregationHints hints_ = {});

    static Block appendGroupingColumn(const Block & aggregated_header, size_t keys_size, bool has_grouping, bool use_nulls);

    [[nodiscard]] String getName() const override { return "Aggregating"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    [[nodiscard]] VectorWithMemoryTracking<size_t> getStepGroups() const override;
    [[nodiscard]] String getStepGroupName(size_t group) const override;

    [[nodiscard]] StepAnalyzer makeAnalyzer() const override;

    void describeActions(JSONBuilder::JSONMap & map) const override;

    void describeActions(FormatSettings &) const override;
    void describePipeline(FormatSettings & settings) const override;

    [[nodiscard]] const AggregationDescription & getDescription() const { return description; }
    [[nodiscard]] const AggregationSettings & getSettings() const { return aggregation_settings; }
    [[nodiscard]] const AggregationHints & getHints() const { return hints; }
    [[nodiscard]] Names getKeyNames() const { return description.getKeyNames(); }
    [[nodiscard]] AggregateDescriptions getAggregateDescriptions() const { return description.getAggregateDescriptions(); }
    [[nodiscard]] bool isFinal() const { return description.final; }

    /// The parameters of the `Aggregator`, for the execution of the step.
    [[nodiscard]] Aggregator::Params makeAggregatorParams() const { return DB::makeAggregatorParams(description, aggregation_settings, hints); }

    /// See `Aggregator::Params::threshold_top_k`; called by the plan optimization.
    void enableThresholdTopK(Aggregator::Params::ThresholdTopKParams threshold_top_k)
    {
        hints.threshold_top_k = threshold_top_k;
    }

    /// Whether the radix partitioned `uniqExact` (see `RadixUniqExactTransform.h`) may compute this aggregation.
    /// Shared by the plan optimization that stamps the statistics key and by `transformPipeline`.
    [[nodiscard]] bool canUseRadixUniqExact() const;
    /// The same with one fixed-size key of `GROUP BY`: the pairs of the key and the argument are partitioned.
    [[nodiscard]] bool canUseRadixUniqExactWithKey() const;

    /// See `Aggregator::Params::bucket_top_k`; called by the plan optimization.
    void enableBucketTopK(const BucketTopK & selection) { hints.bucket_top_k = selection; }

    /// An upper bound of the groups that this aggregation writes to its output on one node that has `groups` groups:
    /// with a selection of `ORDER BY <aggregate> LIMIT n`, only the best groups of each bucket of the hash table.
    [[nodiscard]] Float64 estimateWrittenGroups(Float64 groups, Float64 bytes_per_group) const;

    /// Drops both strategies when the aggregation no longer feeds the original `ORDER BY ... LIMIT`.
    void disableBucketTopK()
    {
        hints.threshold_top_k.reset();
        hints.bucket_top_k = {};
    }

    /// See `Aggregator::Params::having_prefilter_op`; called by the plan optimization.
    void enableHavingPrefilter(Aggregator::Params::HavingPrefilterOp op, UInt64 threshold, size_t count_index)
    {
        hints.having_prefilter_op = op;
        hints.having_prefilter_threshold = threshold;
        hints.having_prefilter_count_index = count_index;
    }

    [[nodiscard]] GroupingSetsParamsList getGroupingSetsParamsList() const { return description.getGroupingSetsParams(); }
    [[nodiscard]] bool isGroupByUseNulls() const { return description.group_by_use_nulls; }

    [[nodiscard]] bool inOrder() const { return sorted_input_columns != 0; }
    [[nodiscard]] bool isMergingSkipped() const { return hints.skip_merging; }
    [[nodiscard]] bool explicitSortingRequired() const { return explicit_sorting_required_for_aggregation_in_order; }
    [[nodiscard]] bool isGroupingSets() const { return !description.grouping_sets.empty(); }
    /// `sort_description_for_merging` is the order of the input. It must be a prefix of `group_by_sort_description`, which
    /// has all keys.
    void applyOrder(const SortDescription & sort_description_for_merging, const SortDescription & group_by_sort_description);
    /// Set by the plan optimization when the input is read in order of the argument of the single `uniqExact`.
    void applyUniqExactInOrder(SortColumnOrder order, size_t layer_prefix)
    {
        hints.uniq_exact_in_order = AggregationHints::UniqExactInOrder{
            .order = std::move(order), .layer_prefix = layer_prefix, .disjoint_streams = false};
    }
    /// Set by `optimizeAggregationInOrder` for a read by parallel replicas, whose order is decided before the projections.
    void setOrderDecidedBeforeProjections() { hints.order_decided_before_projections = true; }
    [[nodiscard]] bool isOrderDecidedBeforeProjections() const { return hints.order_decided_before_projections; }
    [[nodiscard]] bool hasUniqExactInOrder() const { return hints.uniq_exact_in_order.has_value(); }
    void clearUniqExactInOrder() { hints.uniq_exact_in_order.reset(); }
    [[nodiscard]] size_t getUniqExactInOrderLayerPrefix() const
    {
        return hints.uniq_exact_in_order ? hints.uniq_exact_in_order->layer_prefix : 0;
    }
    /// Set when the read is split into layers by the key, so that no value of the argument is in two streams.
    void setUniqExactInOrderDisjointStreams();
    /// The kept-keys cutoff of a trivial `GROUP BY ... LIMIT` (`shared_kept_keys_for_overflow_any`) keeps the values
    /// of the kept keys exact only when this aggregation runs both stages. A partial aggregation whose states are merged
    /// with those of other nodes drops it, the same way `serializeSettings` drops it from a plan shipped to them.
    void disableKeptKeysCutoff()
    {
        if (!aggregation_settings.shared_kept_keys_for_overflow_any)
            return;
        aggregation_settings.shared_kept_keys_for_overflow_any = false;
        aggregation_settings.max_rows_to_group_by = 0;
    }
    void applyTopKOptimization(Aggregator::Params::TopKParams top_k);
    void setTopKThresholdTracker(TopKThresholdTrackerPtr threshold_tracker);
    [[nodiscard]] bool memoryBoundMergingWillBeUsed() const;
    void skipMerging()
    {
        hints.skip_merging = true;
        /// The skip-merging path (`ConvertingAggregatedToChunksSource`) only calls
        /// `Aggregator::convertOneBucketToChunk` and never reaches the top-K threshold merge,
        /// which the first optimization pass may have set. Drop it, like `applyOrder` does.
        hints.threshold_top_k.reset();
    }
    /// `prefix_columns` is the number of leading columns of the group-by sort description
    /// the query is ordered by; the in-order streams may stop only at a boundary of them.
    void setLimitHint(size_t limit, size_t prefix_columns)
    {
        hints.limit = limit;
        hints.limit_prefix_columns = prefix_columns;
    }
    [[nodiscard]] size_t getLimitHint() const { return hints.limit; }
    [[nodiscard]] SortDescription getGroupBySortDescription() const { return description.getNamedKeyOrder(key_order); }

    [[nodiscard]] SortDescription getSortDescription() const override;

    [[nodiscard]] bool canUseProjection() const;
    /// When we apply aggregate projection (which is full), this step will only merge data.
    /// Argument input_stream replaces current single input.
    /// Probably we should replace this step to MergingAggregated later? (now, aggregation-in-order will not work)
    void requestOnlyMergeForAggregateProjection(const SharedHeader & input_header);
    /// When we apply aggregate projection (which is partial), this step should be replaced to AggregatingProjection.
    /// Argument input_stream would be the second input (from projection).
    [[nodiscard]] std::unique_ptr<AggregatingProjectionStep> convertToAggregatingProjection(const SharedHeader & input_header) const;

    static ActionsDAG makeCreatingMissingKeysForGroupingSetDAG(
        const Block & in_header,
        const Block & out_header,
        const GroupingSetsParamsList & grouping_sets_params,
        UInt64 group,
        bool group_by_use_nulls);

    void serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const override;
    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override
    {
        return !inOrder() && !explicit_sorting_required_for_aggregation_in_order;
    }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    void enableMemoryBoundMerging() { memory_bound_merging_of_aggregation_results_enabled = true; }

    /// AggregatingStep does not contain any ActionDAGs.
    /// All the expressions used in the AggregatingStep must be evaluated before that.
    [[nodiscard]] bool hasCorrelatedExpressions() const override { return false; }

    /// Set during query-plan optimization (see setAggregationHashTableCacheKeys). A non-zero key
    /// enables hash-table-size preallocation; StatsCollectingParams treats key == 0 as disabled.
    void setStatsCacheKey(UInt64 stats_cache_key) { aggregation_settings.stats_collecting_params.setKey(stats_cache_key); }
    [[nodiscard]] bool getFinal() const noexcept { return description.final; }
    void setFinal(bool new_value);
    void setProduceResultsInBucketOrder(bool new_value) { should_produce_results_in_order_of_bucket_number = new_value; }
    /// Replaces the function and the arguments of one aggregate; the name and the type of its result column stay.
    void replaceAggregateFunction(size_t aggregate, AggregateFunctionPtr function, const Names & argument_names);
    /// Re-bases the aggregation onto a new input with a different key set; aggregates unchanged.
    void rebaseOntoInput(const SharedHeader & new_input_header, const Names & new_keys);
    [[nodiscard]] size_t getMaxBlockSizeForAggregationInOrder() const noexcept { return aggregation_in_order_max_block_bytes; }
    [[nodiscard]] size_t getMergeThreads() const noexcept { return merge_threads; }
    [[nodiscard]] size_t getTemporaryDataMergeThreads() const noexcept { return temporary_data_merge_threads; }
    [[nodiscard]] bool shouldProduceResultsInBucketOrder() const noexcept { return should_produce_results_in_order_of_bucket_number; }
    void setShouldProduceResultsInBucketOrder(bool new_value) { should_produce_results_in_order_of_bucket_number = new_value; }
    [[nodiscard]] bool usingMemoryBoundMerging() const noexcept { return memory_bound_merging_of_aggregation_results_enabled; }

    [[nodiscard]] bool supportsDataflowStatisticsCollection() const override;

private:
    void updateOutputHeader() override;
    [[nodiscard]] SharedHeader makeOutputHeader() const;

    void setKeyOrder(const SortDescription & sort_description_for_merging, const SortDescription & group_by_sort_description);
    /// The order of the input: positions in the input header.
    [[nodiscard]] PositionalSortDescription getInputSortDescription() const;
    /// The same with names, for `EXPLAIN` and for the serialized plan.
    [[nodiscard]] SortDescription getNamedInputSortDescription() const;
    /// The order of the argument of the `uniqExact`, see `AggregationHints::UniqExactInOrder`.
    [[nodiscard]] PositionalSortDescription getUniqExactSortDescription() const;

    void transformPipelineImpl(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings);

    /// Returns nullptr when the adaptive aggregator can engage, and otherwise a short reason for the trace log.
    /// `params` are the parameters that the pipeline will use.
    [[nodiscard]] const char *
    adaptiveAggregatorRejectionReason(const Aggregator::Params & params, const QueryPipelineBuilder & pipeline) const;

    /// Replaces the aggregation by the radix partitioned `uniqExact` (see `RadixUniqExactTransform.h`), if `canUseRadixUniqExact`.
    void buildRadixUniqExact(
        QueryPipelineBuilder & pipeline,
        const AggregatingTransformParamsPtr & transform_params,
        size_t max_threads,
        size_t new_temporary_data_merge_threads,
        const StatsCollectingParams & stats_collecting_params,
        bool spill_on_request) const;

    /// Adds the transforms before the ordinary aggregation that compute it by the radix partitioning of the pairs, unless there
    /// are too many groups (see `RadixUniqExactGroupTransform.h`), if `canUseRadixUniqExactWithKey`. The transforms that return
    /// the result have to be added after the ordinary aggregation.
    RadixUniqExactGroupStatePtr addRadixUniqExactGroupRouting(
        QueryPipelineBuilder & pipeline,
        const Aggregator::Params & aggregator_params,
        size_t max_threads,
        size_t new_temporary_data_merge_threads,
        const StatsCollectingParams & stats_collecting_params,
        bool spill_on_request) const;

    AggregationDescription description;
    AggregationSettings aggregation_settings;
    AggregationHints hints;

    /// The order of all keys, for the final merge of the data aggregated in order. `column_number` is an index in
    /// `description.keys`, that is also the position of the key in the aggregated data.
    PositionalSortDescription key_order;
    /// The input is sorted by this number of the first columns of `key_order`. Zero if the aggregation is not in order.
    size_t sorted_input_columns = 0;
    bool explicit_sorting_required_for_aggregation_in_order;
    size_t aggregation_in_order_max_block_bytes;

    /// These settings are used to determine if we should resize pipeline to 1 at the end.
    bool should_produce_results_in_order_of_bucket_number;
    bool memory_bound_merging_of_aggregation_results_enabled;

    /// Like the resources in `AggregationSettings`, these are not serialized. Zero threads mean the values of the server
    /// that executes the step.
    size_t merge_threads;
    size_t temporary_data_merge_threads;
    bool storage_has_evenly_distributed_read;

    Processors aggregating_in_order;
    Processors aggregating_sorted;
    Processors finalizing;

    Processors aggregating;
};

class AggregatingProjectionStep : public IQueryPlanStep
{
public:
    /// The first input is the one of `description_`, and the second one has the states from the projection.
    AggregatingProjectionStep(
        AggregationDescription description_,
        SharedHeader projection_header,
        AggregationSettings aggregation_settings_,
        AggregationHints hints_,
        size_t merge_threads_,
        size_t temporary_data_merge_threads_);

    [[nodiscard]] String getName() const override { return "AggregatingProjection"; }
    QueryPipelineBuilderPtr updatePipeline(QueryPipelineBuilders pipelines, const BuildQueryPipelineSettings & settings) override;

    [[nodiscard]] VectorWithMemoryTracking<size_t> getStepGroups() const override;
    [[nodiscard]] String getStepGroupName(size_t group) const override;

    [[nodiscard]] StepAnalyzer makeAnalyzer() const override;

    [[nodiscard]] AggregateDescriptions getAggregateDescriptions() const { return description.getAggregateDescriptions(); }

private:
    void updateOutputHeader() override;

    /// The aggregation of the first input, which has the rows of the parts without the projection.
    AggregationDescription description;
    /// The same aggregation over the second input, which has the states from the projection.
    AggregationDescription projection_description;
    AggregationSettings aggregation_settings;
    AggregationHints hints;
    size_t merge_threads;
    size_t temporary_data_merge_threads;

    Processors aggregating;
};

}
