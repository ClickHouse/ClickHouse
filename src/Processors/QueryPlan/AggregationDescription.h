#pragma once

#include <Core/ColumnNumbers.h>
#include <Core/SortDescription.h>
#include <Interpreters/AggregationSettings.h>
#include <Interpreters/Aggregator.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class ReadBuffer;
class WriteBuffer;
struct QueryPlanSerializationSettings;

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

    /// The keys, the aggregates and the top-K for `EXPLAIN`.
    void explain(ExplainFormatSettings & settings) const;
    void explain(JSONBuilder::JSONMap & map) const;

    void replaceAggregateFunction(size_t aggregate, AggregateFunctionPtr function, const Names & argument_names);

private:
    void bind(const Names & key_names, const AggregateDescriptions & named_aggregates);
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
