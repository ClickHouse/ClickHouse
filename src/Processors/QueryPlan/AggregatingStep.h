#pragma once

#include <Core/Block.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block_fwd.h>
#include <Interpreters/Aggregator.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <QueryPipeline/SizeLimits.h>
#include <Storages/SelectQueryInfo.h>

namespace DB
{

struct AggregatingTransformParams;
class ReadBuffer;
class WriteBuffer;
struct QueryPlanSerializationSettings;
using AggregatingTransformParamsPtr = std::shared_ptr<AggregatingTransformParams>;

Block appendGroupingSetColumn(Block header);
Block generateOutputHeader(const Block & input_header, const Names & keys, bool use_nulls);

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

/// The inputs of the choice of the aggregation method that are not in the plan already: `AggregationHashVersion` and
/// the two user switches (`Aggregator::Params::enable_packed_string_keys`,
/// `Aggregator::Params::enable_fixed_and_packed_string_keys`). The bytes of `Aggregating` from version 2 and of
/// `MergingAggregated` from version 1 carry them, so that all processes of a query number the two-level buckets in the
/// same way (see `DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_HASH_VERSION`).
struct AggregationMethods
{
    AggregationHashVersion hash_version = AggregationHashVersion::Latest;
    bool enable_packed_string_keys = true;
    bool enable_fixed_and_packed_string_keys = true;
};

AggregationMethods aggregationMethodsOf(const Aggregator::Params & params);
void serializeAggregationMethods(const AggregationMethods & methods, WriteBuffer & out);
AggregationMethods deserializeAggregationMethods(ReadBuffer & in);

/// Takes them from the settings of a plan whose steps do not carry them: the plan comes from a peer below the gate.
/// Such a peer may still send `enable_nullable_fixed_and_packed_string_keys_in_aggregation`.
AggregationMethods aggregationMethodsFromSettings(const QueryPlanSerializationSettings & settings);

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
        bool explicit_sorting_required_for_aggregation_in_order_);

    static Block appendGroupingColumn(const Block & block, const Names & keys, bool has_grouping, bool use_nulls);

    [[nodiscard]] String getName() const override { return "Aggregating"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    [[nodiscard]] VectorWithMemoryTracking<size_t> getStepGroups() const override;
    [[nodiscard]] String getStepGroupName(size_t group) const override;

    [[nodiscard]] StepAnalyzer makeAnalyzer() const override;

    void describeActions(JSONBuilder::JSONMap & map) const override;

    void describeActions(FormatSettings &) const override;
    void describePipeline(FormatSettings & settings) const override;

    [[nodiscard]] const Aggregator::Params & getParams() const { return params; }
    [[nodiscard]] bool isFinal() const { return final; }

    /// See `Aggregator::Params::threshold_top_k`; called by the plan optimization.
    void enableThresholdTopK(Aggregator::Params::ThresholdTopKParams threshold_top_k)
    {
        params.threshold_top_k = threshold_top_k;
    }

    void disableThresholdTopK() { params.threshold_top_k.reset(); }

    /// Whether the radix partitioned `uniqExact` (see `RadixUniqExactTransform.h`) may compute this aggregation.
    /// Shared by the plan optimization that stamps the statistics key and by `transformPipeline`.
    [[nodiscard]] bool canUseRadixUniqExact() const;

    /// See `Aggregator::Params::bucket_top_k`; called by the plan optimization.
    void enableBucketTopK(
        size_t n,
        bool ascending,
        size_t rank_index,
        Aggregator::Params::BucketTopKExtremum extremum = Aggregator::Params::BucketTopKExtremum::None)
    {
        params.bucket_top_k = n;
        params.bucket_top_k_ascending = ascending;
        params.bucket_top_k_rank_index = rank_index;
        params.bucket_top_k_extremum = extremum;
    }

    void enableResultBucketTopK(size_t n, int direction, int nulls_direction, size_t rank_index)
    {
        params.result_bucket_top_k = n;
        params.result_bucket_top_k_direction = direction;
        params.result_bucket_top_k_nulls_direction = nulls_direction;
        params.result_bucket_top_k_rank_index = rank_index;
    }

    /// An upper bound of the groups that this aggregation writes to its output on one node that has `groups` groups:
    /// with a selection of `ORDER BY <aggregate> LIMIT n`, only the best groups of each bucket of the hash table.
    [[nodiscard]] Float64 estimateWrittenGroups(Float64 groups, Float64 bytes_per_group) const;

    void disableBucketTopK()
    {
        params.bucket_top_k = 0;
        params.result_bucket_top_k = 0;
    }

    /// See `Aggregator::Params::having_prefilter_op`; called by the plan optimization.
    void enableHavingPrefilter(Aggregator::Params::HavingPrefilterOp op, UInt64 threshold, size_t count_index)
    {
        params.having_prefilter_op = op;
        params.having_prefilter_threshold = threshold;
        params.having_prefilter_count_index = count_index;
    }

    [[nodiscard]] const auto & getGroupingSetsParamsList() const { return grouping_sets_params; }
    [[nodiscard]] bool isGroupByUseNulls() const { return group_by_use_nulls; }

    [[nodiscard]] bool inOrder() const { return !sort_description_for_merging.empty(); }
    [[nodiscard]] bool isMergingSkipped() const { return skip_merging; }
    [[nodiscard]] bool explicitSortingRequired() const { return explicit_sorting_required_for_aggregation_in_order; }
    [[nodiscard]] bool isGroupingSets() const { return !grouping_sets_params.empty(); }
    void applyOrder(SortDescription sort_description_for_merging_, SortDescription group_by_sort_description_);
    /// Set by the plan optimization when the input is ordered by the current time (`nowInBlock`, `nowInBlock64`
    /// or a monotonic function of them): the input is unbounded in the typical case (a streaming query), so every group
    /// is emitted as soon as the value of the order key changes, instead of being accumulated into a block of
    /// `max_block_size` groups.
    ///
    /// With `unbounded_input` (a `STREAM` read) the streams are merged into one before the aggregation: merging the
    /// results of several streams in order waits for the next block of every stream, and a stream of an unbounded
    /// input may receive no data for an indefinite time.
    void enableFlushOnOrderKeyChange(bool unbounded_input)
    {
        flush_on_order_key_change = true;
        flush_on_order_key_change_single_stream = unbounded_input;
    }
    [[nodiscard]] bool isFlushOnOrderKeyChange() const { return flush_on_order_key_change; }
    /// Set by the planner of streaming queries: the input never ends, so the aggregation can return anything only
    /// if every group is emitted at the change of the order key (see `enableFlushOnOrderKeyChange`). If the plan
    /// optimization did not turn it on, building the pipeline throws an exception instead of running a query that
    /// accumulates the groups indefinitely and returns nothing.
    void requireFlushOnOrderKeyChange() { flush_on_order_key_change_required = true; }
    /// Set by the plan optimization when the input is read in order of the argument of the single `uniqExact`.
    void applyUniqExactInOrder(SortDescription sort_description, size_t layer_prefix)
    {
        uniq_exact_in_order = std::move(sort_description);
        uniq_exact_in_order_layer_prefix = layer_prefix;
    }
    /// Set by `optimizeAggregationInOrder` for a read by parallel replicas, whose order is decided before the projections.
    void setOrderDecidedBeforeProjections() { order_decided_before_projections = true; }
    [[nodiscard]] bool isOrderDecidedBeforeProjections() const { return order_decided_before_projections; }
    [[nodiscard]] bool hasUniqExactInOrder() const { return !uniq_exact_in_order.empty(); }
    void clearUniqExactInOrder()
    {
        uniq_exact_in_order.clear();
        uniq_exact_in_order_layer_prefix = 0;
        uniq_exact_in_order_disjoint_streams = false;
    }
    [[nodiscard]] size_t getUniqExactInOrderLayerPrefix() const { return uniq_exact_in_order_layer_prefix; }
    /// Set when the read is split into layers by the key, so that no value of the argument is in two streams.
    void setUniqExactInOrderDisjointStreams() { uniq_exact_in_order_disjoint_streams = true; }
    /// The kept-keys cutoff of a trivial `GROUP BY ... LIMIT` (`shared_kept_keys_for_overflow_any`) keeps the values
    /// of the kept keys exact only when this aggregation runs both stages. A partial aggregation whose states are merged
    /// with those of other nodes drops it, the same way `serializeSettings` drops it from a plan shipped to them.
    void disableKeptKeysCutoff()
    {
        if (!params.shared_kept_keys_for_overflow_any)
            return;
        params.shared_kept_keys_for_overflow_any = false;
        params.max_rows_to_group_by = 0;
    }
    void applyTopKOptimization(Aggregator::Params::TopKParams top_k);
    void setTopKThresholdTracker(TopKThresholdTrackerPtr threshold_tracker);
    [[nodiscard]] bool memoryBoundMergingWillBeUsed() const;
    void skipMerging()
    {
        skip_merging = true;
        /// The skip-merging path (`ConvertingAggregatedToChunksSource`) only calls
        /// `Aggregator::convertOneBucketToChunk` and never reaches the top-K threshold merge,
        /// which the first optimization pass may have set. Drop it, like `applyOrder` does.
        params.threshold_top_k.reset();
    }
    /// `prefix_columns` is the number of leading columns of the group-by sort description
    /// the query is ordered by; the in-order streams may stop only at a boundary of them.
    void setLimitHint(size_t limit, size_t prefix_columns)
    {
        limit_hint = limit;
        limit_hint_prefix_columns = prefix_columns;
    }
    [[nodiscard]] size_t getLimitHint() const { return limit_hint; }
    [[nodiscard]] const SortDescription & getGroupBySortDescription() const { return group_by_sort_description; }

    [[nodiscard]] const SortDescription & getSortDescription() const override;

    [[nodiscard]] bool canUseProjection() const;
    /// Returns nullptr when the adaptive aggregator can engage, and otherwise a short reason
    /// for the trace log.
    [[nodiscard]] const char * adaptiveAggregatorRejectionReason(const QueryPipelineBuilder & pipeline) const;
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
        return sort_description_for_merging.empty() && !explicit_sorting_required_for_aggregation_in_order;
    }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    void enableMemoryBoundMerging() { memory_bound_merging_of_aggregation_results_enabled = true; }

    /// AggregatingStep does not contain any ActionDAGs.
    /// All the expressions used in the AggregatingStep must be evaluated before that.
    [[nodiscard]] bool hasCorrelatedExpressions() const override { return false; }

    [[nodiscard]] Aggregator::Params getAggregatorParameters() const { return params; }
    /// Set during query-plan optimization (see setAggregationHashTableCacheKeys). A non-zero key
    /// enables hash-table-size preallocation; StatsCollectingParams treats key == 0 as disabled.
    void setStatsCacheKey(UInt64 stats_cache_key) { params.stats_collecting_params.setKey(stats_cache_key); }
    [[nodiscard]] bool getFinal() const noexcept { return final; }
    void setFinal(bool new_value);
    void setProduceResultsInBucketOrder(bool new_value) { should_produce_results_in_order_of_bucket_number = new_value; }
    /// Replaces the function and the arguments of one aggregate; the name and the type of its result column stay.
    void replaceAggregateFunction(size_t aggregate, AggregateFunctionPtr function, Names argument_names);
    /// Re-bases the aggregation onto a new input with a different key set; aggregates unchanged.
    void rebaseOntoInput(const SharedHeader & new_input_header, Names new_keys);
    [[nodiscard]] size_t getMaxBlockSize() const noexcept { return max_block_size; }
    [[nodiscard]] size_t getMaxBlockSizeForAggregationInOrder() const noexcept { return aggregation_in_order_max_block_bytes; }
    [[nodiscard]] size_t getMergeThreads() const noexcept { return merge_threads; }
    [[nodiscard]] size_t getTemporaryDataMergeThreads() const noexcept { return temporary_data_merge_threads; }
    [[nodiscard]] bool shouldProduceResultsInBucketOrder() const noexcept { return should_produce_results_in_order_of_bucket_number; }
    void setShouldProduceResultsInBucketOrder(bool new_value) { should_produce_results_in_order_of_bucket_number = new_value; }
    [[nodiscard]] bool usingMemoryBoundMerging() const noexcept { return memory_bound_merging_of_aggregation_results_enabled; }

    [[nodiscard]] bool supportsDataflowStatisticsCollection() const override;

private:
    void updateOutputHeader() override;

    void transformPipelineImpl(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings);

    /// Replaces the aggregation by the radix partitioned `uniqExact` (see `RadixUniqExactTransform.h`), if `canUseRadixUniqExact`.
    void buildRadixUniqExact(
        QueryPipelineBuilder & pipeline,
        const AggregatingTransformParamsPtr & transform_params,
        size_t max_threads,
        size_t new_temporary_data_merge_threads,
        const StatsCollectingParams & stats_collecting_params,
        bool spill_on_request) const;

    Aggregator::Params params;
    GroupingSetsParamsList grouping_sets_params;
    bool final;
    size_t max_block_size;
    size_t aggregation_in_order_max_block_bytes;
    size_t merge_threads;
    size_t temporary_data_merge_threads;
    bool skip_merging = false; // if we aggregate partitioned data merging is not needed

    bool storage_has_evenly_distributed_read;
    bool group_by_use_nulls;

    /// Both sort descriptions are needed for aggregate-in-order optimization.
    /// Both sort descriptions are subset of GROUP BY key columns (or monotonic functions over it).
    /// Sort description for merging is a sort description for input and a prefix of group_by_sort_description.
    /// group_by_sort_description contains all GROUP BY keys and is used for final merging of aggregated data.
    SortDescription sort_description_for_merging;
    SortDescription group_by_sort_description;
    /// The input is sorted by the argument of the single `uniqExact`, which then counts its changes.
    SortDescription uniq_exact_in_order;
    /// The number of sorting key columns the read can be split into layers by, or 0.
    size_t uniq_exact_in_order_layer_prefix = 0;
    bool uniq_exact_in_order_disjoint_streams = false;
    bool order_decided_before_projections = false;
    /// See `enableFlushOnOrderKeyChange`.
    bool flush_on_order_key_change = false;
    bool flush_on_order_key_change_single_stream = false;
    /// See `requireFlushOnOrderKeyChange`.
    bool flush_on_order_key_change_required = false;

    /// These settings are used to determine if we should resize pipeline to 1 at the end.
    bool should_produce_results_in_order_of_bucket_number;
    bool memory_bound_merging_of_aggregation_results_enabled;
    bool explicit_sorting_required_for_aggregation_in_order;

    size_t limit_hint = 0;
    size_t limit_hint_prefix_columns = 0;

    Processors aggregating_in_order;
    Processors aggregating_sorted;
    Processors finalizing;

    Processors aggregating;
};

class AggregatingProjectionStep : public IQueryPlanStep
{
public:
    AggregatingProjectionStep(
        SharedHeaders input_headers_,
        Aggregator::Params params_,
        bool final_,
        size_t merge_threads_,
        size_t temporary_data_merge_threads_
    );

    [[nodiscard]] String getName() const override { return "AggregatingProjection"; }
    QueryPipelineBuilderPtr updatePipeline(QueryPipelineBuilders pipelines, const BuildQueryPipelineSettings & settings) override;

    [[nodiscard]] VectorWithMemoryTracking<size_t> getStepGroups() const override;
    [[nodiscard]] String getStepGroupName(size_t group) const override;

    [[nodiscard]] StepAnalyzer makeAnalyzer() const override;

    [[nodiscard]] const Aggregator::Params & getParams() const { return params; }

private:
    void updateOutputHeader() override;

    Aggregator::Params params;
    bool final;
    size_t merge_threads;
    size_t temporary_data_merge_threads;

    Processors aggregating;
};

}
