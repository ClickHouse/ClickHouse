#pragma once

#include <Core/ColumnNumbers.h>
#include <Core/SortDescription.h>
#include <Interpreters/Aggregator.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class ReadBuffer;
class WriteBuffer;
struct QueryPlanSerializationSettings;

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

void serializeAggregationMethods(const AggregationMethods & methods, WriteBuffer & out);
AggregationMethods deserializeAggregationMethods(ReadBuffer & in);

/// Takes them from the settings of a plan whose steps do not carry them: the plan comes from a peer below the gate.
/// Such a peer may still send `enable_nullable_fixed_and_packed_string_keys_in_aggregation`.
AggregationMethods aggregationMethodsFromSettings(const QueryPlanSerializationSettings & settings);

/// `AggregateDescription` with positions of the arguments instead of their names.
struct PositionalAggregateDescription
{
    AggregateFunctionPtr function;
    Array parameters;
    /// When the input has the states (see `AggregationDescription::only_merge`), the only one is the column with the state.
    ColumnNumbers arguments;
    /// The names of the arguments of the source aggregation when the input has the states. There are no such columns in
    /// the input: the names are for `EXPLAIN` and for the serialized plan. Otherwise empty.
    Names argument_labels;
    String column_name;
};

using PositionalAggregateDescriptions = VectorWithMemoryTracking<PositionalAggregateDescription>;

/// What a plan step aggregates: all that defines the result and the columns of the output. The step writes it in its bytes.
/// The columns are positions in `input_header`. When a step gets another header, it calls `rebind`.
struct AggregationDescription
{
    /// The flags, see the members with the same names.
    struct Flags
    {
        bool final = false;
        bool only_merge = false;
        bool overflow_row = false;
        bool group_by_use_nulls = false;
    };

    /// Finds the columns with these names in the header. A name that several columns have is the first of them.
    AggregationDescription(
        SharedHeader input_header_,
        const Names & key_names,
        const AggregateDescriptions & named_aggregates,
        const GroupingSetsParamsList & grouping_sets_,
        const Flags & flags,
        const AggregationMethods & methods_);

    SharedHeader input_header;

    ColumnNumbers keys;
    /// The keys of each grouping set, as indexes in `keys`. The set does not have the other keys.
    VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> grouping_sets;
    PositionalAggregateDescriptions aggregates;

    bool final = false;
    /// The input has the states of the aggregates, not their arguments. Its first columns are the keys and then the
    /// states, in the order of the description, because `Aggregator` reads such an input in this way. With grouping sets
    /// the order can be different: `MergingAggregatedTransform` reorders the columns for each set.
    bool only_merge = false;
    bool overflow_row = false;
    bool group_by_use_nulls = false;

    /// Its `threshold_tracker` is always empty: see `AggregationHints::top_k_threshold_tracker`.
    std::optional<Aggregator::Params::TopKParams> top_k;
    AggregationMethods methods;

    [[nodiscard]] Names getKeyNames() const;
    [[nodiscard]] AggregateDescriptions getAggregateDescriptions() const;
    [[nodiscard]] GroupingSetsParamsList getGroupingSetsParams() const;

    /// The keys and the aggregates, without `__grouping_set`.
    [[nodiscard]] Block getAggregatedHeader() const;

    /// Finds the columns with the same names in the new header.
    void rebind(SharedHeader new_input_header);
    /// The same with other keys.
    void rebind(SharedHeader new_input_header, const Names & key_names);
    /// The same with other keys and aggregates.
    void rebind(SharedHeader new_input_header, const Names & key_names, const AggregateDescriptions & named_aggregates);
    /// The new input has the states of the same aggregation, so the step only merges them.
    void rebindToStates(SharedHeader new_input_header);

    /// Finds the columns of `sort_description` among the keys: `column_number` is an index in `keys`, which does not depend
    /// on the header.
    [[nodiscard]] PositionalSortDescription bindKeyOrder(const SortDescription & sort_description) const;
    /// The opposite: the names of the keys.
    [[nodiscard]] SortDescription getNamedKeyOrder(const PositionalSortDescription & key_order) const;

    void replaceAggregateFunction(size_t aggregate, AggregateFunctionPtr function, const Names & argument_names);

private:
    void bind(const Names & key_names, const AggregateDescriptions & named_aggregates);
};

/// How a plan step aggregates: the limits and the switches of the user. A serialized plan carries them as plan settings.
struct AggregationSettings
{
    size_t max_block_size = 0;

    size_t max_rows_to_group_by = 0;
    OverflowMode group_by_overflow_mode = OverflowMode::THROW;
    /// See `Aggregator::Params::shared_kept_keys_for_overflow_any`. It is not serialized on purpose: a serialized plan has
    /// no `max_rows_to_group_by` instead.
    bool shared_kept_keys_for_overflow_any = false;

    size_t group_by_two_level_threshold = 0;
    size_t group_by_two_level_threshold_bytes = 0;

    size_t max_bytes_before_external_group_by = 0;
    size_t min_bytes_before_external_group_by = 0;
    size_t min_free_disk_space = 0;

    bool empty_result_for_aggregation_by_empty_set = false;

    bool compile_aggregate_expressions = false;
    size_t min_count_to_compile_aggregate_expression = 0;

    bool enable_prefetch = false;
    bool optimize_group_by_constant_keys = false;
    float min_hit_rate_to_use_consecutive_keys_optimization = 0;
    StatsCollectingParams stats_collecting_params = {};

    bool enable_producing_buckets_out_of_order_in_aggregation = true;
    bool enable_parallel_single_level_merge = false;
    bool enable_parallel_single_level_merge_by_index = true;

    bool enable_adaptive_aggregator = false;
    UInt64 adaptive_aggregator_freeze_threshold = 0;
    UInt64 adaptive_aggregator_freeze_threshold_bytes = 0;
    bool adaptive_aggregator_disable_thaw = false;
    bool adaptive_aggregator_combine_rows = false;

    bool use_aggregation_memory_tracker = true;

    /// See `Aggregator::Params::use_key_range_hints` and `Aggregator::Params::use_key_run_hints`. The choices by the
    /// properties of the blocks do not change the result, so they are not serialized: the reader of a plan takes its own.
    bool use_key_range_hints = false;
    bool use_key_run_hints = false;

    /// The resources of the server that executes the step. They are not serialized: the reader of a plan takes its own.
    /// Zero threads mean the `max_threads` of that server.
    size_t max_threads = 0;
    TemporaryDataOnDiskScopePtr tmp_data_scope = nullptr;
};

/// What the plan optimizations found out about the plan around the aggregation. A step without them returns a correct
/// result, only slower, so they are not serialized: the reader of a plan can find them again.
/// The hints are true only for this place of the plan, so a rewrite that moves the step must drop those that it breaks.
struct AggregationHints
{
    /// See the fields of `Aggregator::Params` with the same names.
    BucketTopK bucket_top_k;
    std::optional<Aggregator::Params::ThresholdTopKParams> threshold_top_k;

    Aggregator::Params::HavingPrefilterOp having_prefilter_op = Aggregator::Params::HavingPrefilterOp::Disabled;
    UInt64 having_prefilter_threshold = 0;
    size_t having_prefilter_count_index = 0;

    /// See `Aggregator::Params::TopKParams::threshold_tracker`. It connects this step to the reading step of the same plan.
    TopKThresholdTrackerPtr top_k_threshold_tracker;

    /// No group is in two input streams, so the merge of the streams is not needed.
    bool skip_merging = false;

    /// Only the first `limit` groups in the order of the aggregation are read. The in-order streams may stop only at a
    /// boundary of the first `limit_prefix_columns` columns of the `GROUP BY` sort description.
    size_t limit = 0;
    size_t limit_prefix_columns = 0;

    /// The input is sorted by the argument of the single `uniqExact`, which then counts its changes.
    struct UniqExactInOrder
    {
        SortColumnOrder order;
        /// The number of sorting key columns the read can be split into layers by, or 0.
        size_t layer_prefix = 0;
        /// The read is split into layers by the key, so that no value of the argument is in two streams.
        bool disjoint_streams = false;
    };
    std::optional<UniqExactInOrder> uniq_exact_in_order;

    /// Set by `optimizeAggregationInOrder` for a read by parallel replicas, whose order is decided before the projections.
    bool order_decided_before_projections = false;

    /// For the same aggregation over another input: without the hints about the streams and the order of the input and
    /// about the groups that the step above reads.
    [[nodiscard]] AggregationHints forAnotherInput() const;
};

Aggregator::Params makeAggregatorParams(
    const AggregationDescription & description, const AggregationSettings & settings, const AggregationHints & hints);

/// For the steps `Rollup` and `Cube`. They merge the states of an aggregation, so `only_merge` is set in `description`.
Aggregator::Params makeGroupByModifierParams(const AggregationDescription & description, const AggregationSettings & settings);

}
