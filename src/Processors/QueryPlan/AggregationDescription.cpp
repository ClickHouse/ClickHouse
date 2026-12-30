#include <Processors/QueryPlan/AggregationDescription.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteHelpers.h>
#include <Processors/QueryPlan/BoundActions.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Common/Exception.h>
#include <Common/iota.h>

#include <algorithm>
#include <fmt/ranges.h>

namespace DB
{

namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsBool enable_fixed_and_packed_string_keys_in_aggregation;
    extern const QueryPlanSerializationSettingsBool enable_nullable_fixed_and_packed_string_keys_in_aggregation;
    extern const QueryPlanSerializationSettingsBool enable_packed_string_keys_in_aggregation;
}

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

AggregationMethods aggregationMethodsOf(const Aggregator::Params & params)
{
    return {
        .hash_version = params.hash_version,
        .enable_packed_string_keys = params.enable_packed_string_keys,
        .enable_fixed_and_packed_string_keys = params.enable_fixed_and_packed_string_keys,
    };
}

void serializeAggregationMethods(const AggregationMethods & methods, WriteBuffer & out)
{
    /// A reader at the gate of this format knows every hash version up to `AggregationHashVersion::Latest` of this
    /// binary. A later hash version needs a gate of its own, and the writer must write a lower version to an older peer.
    writeVarUInt(static_cast<UInt64>(methods.hash_version), out);

    /// Bit layout: 1=enable_packed_string_keys, 2=enable_fixed_and_packed_string_keys.
    UInt8 flags = 0;
    if (methods.enable_packed_string_keys)
        flags |= 1;
    if (methods.enable_fixed_and_packed_string_keys)
        flags |= 2;
    writeIntBinary(flags, out);
}

AggregationMethods deserializeAggregationMethods(ReadBuffer & in)
{
    UInt64 hash_version = 0;
    readVarUInt(hash_version, in);
    if (hash_version > static_cast<UInt64>(AggregationHashVersion::Latest))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The aggregation hash version {} in a serialized query plan is above the latest known version {}",
            hash_version, static_cast<UInt64>(AggregationHashVersion::Latest));

    UInt8 flags = 0;
    readIntBinary(flags, in);
    if (flags & ~UInt8(3))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Unknown bits in the aggregation methods of a serialized query plan: {}", static_cast<UInt32>(flags));

    return {
        .hash_version = static_cast<AggregationHashVersion>(hash_version),
        .enable_packed_string_keys = bool(flags & 1),
        .enable_fixed_and_packed_string_keys = bool(flags & 2),
    };
}

AggregationMethods aggregationMethodsFromSettings(const QueryPlanSerializationSettings & settings)
{
    return {
        .hash_version = settings[QueryPlanSerializationSetting::enable_nullable_fixed_and_packed_string_keys_in_aggregation]
            ? AggregationHashVersion::NullableKeysAndPackedString
            : AggregationHashVersion::Initial,
        .enable_packed_string_keys = settings[QueryPlanSerializationSetting::enable_packed_string_keys_in_aggregation],
        .enable_fixed_and_packed_string_keys = settings[QueryPlanSerializationSetting::enable_fixed_and_packed_string_keys_in_aggregation],
    };
}

AggregationDescription::AggregationDescription(
    SharedHeader input_header_,
    const Aggregator::Params & params,
    const GroupingSetsParamsList & grouping_sets_,
    bool final_,
    bool group_by_use_nulls_)
    : input_header(std::move(input_header_))
    , final(final_)
    , only_merge(params.only_merge)
    , overflow_row(params.overflow_row)
    , group_by_use_nulls(group_by_use_nulls_)
    , top_k(params.top_k)
    , methods(aggregationMethodsOf(params))
{
    if (top_k)
        top_k->threshold_tracker = nullptr;

    grouping_sets.reserve(grouping_sets_.size());
    for (const auto & grouping_set : grouping_sets_)
    {
        auto & used_keys = grouping_sets.emplace_back();
        used_keys.reserve(grouping_set.used_keys.size());
        for (const auto & name : grouping_set.used_keys)
        {
            const auto it = std::ranges::find(params.keys, name);
            if (it == params.keys.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} of a grouping set is not a key of the aggregation", name);
            used_keys.push_back(it - params.keys.begin());
        }
    }

    bind(params.keys, params.aggregates);
}

void AggregationDescription::bind(const Names & key_names, const AggregateDescriptions & named_aggregates)
{
    PositionalAggregateDescriptions new_aggregates;
    new_aggregates.reserve(named_aggregates.size());
    for (const auto & aggregate : named_aggregates)
        new_aggregates.push_back({
            .function = aggregate.function,
            .parameters = aggregate.parameters,
            .arguments = bindColumnNames(only_merge ? Names{aggregate.column_name} : aggregate.argument_names, *input_header),
            .argument_labels = only_merge ? aggregate.argument_names : Names{},
            .column_name = aggregate.column_name});

    if (only_merge && grouping_sets.empty())
    {
        Names expected_names = key_names;
        for (const auto & aggregate : named_aggregates)
            expected_names.push_back(aggregate.column_name);

        for (size_t i = 0; i < expected_names.size(); ++i)
            if (i >= input_header->columns() || input_header->getByPosition(i).name != expected_names[i])
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The input of an aggregation that merges states must start with the columns {}, got {}",
                    fmt::join(expected_names, ", "), input_header->dumpNames());

        keys.resize(key_names.size());
        iota(keys.data(), keys.size(), size_t(0));
    }
    else
        keys = bindColumnNames(key_names, *input_header);

    aggregates = std::move(new_aggregates);
}

void AggregationDescription::rebind(SharedHeader new_input_header)
{
    if (new_input_header != input_header)
        rebind(std::move(new_input_header), getKeyNames());
}

void AggregationDescription::rebind(SharedHeader new_input_header, const Names & key_names)
{
    const auto named_aggregates = getAggregateDescriptions();
    input_header = std::move(new_input_header);
    bind(key_names, named_aggregates);
}

void AggregationDescription::rebindToStates(SharedHeader new_input_header)
{
    const auto key_names = getKeyNames();
    const auto named_aggregates = getAggregateDescriptions();
    only_merge = true;
    input_header = std::move(new_input_header);
    bind(key_names, named_aggregates);
}

PositionalSortDescription AggregationDescription::bindKeyOrder(const SortDescription & sort_description) const
{
    const auto key_names = getKeyNames();

    PositionalSortDescription result;
    result.min_count_to_compile_sort_description = sort_description.min_count_to_compile_sort_description;
    result.compile_sort_description = sort_description.compile_sort_description;
    result.reserve(sort_description.size());
    for (const auto & column : sort_description)
    {
        const auto it = std::ranges::find(key_names, column.column_name);
        if (it == key_names.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Column {} of the sort description is not a key of the aggregation", column.column_name);
        result.emplace_back(column, static_cast<size_t>(it - key_names.begin()));
    }
    return result;
}

SortDescription AggregationDescription::getNamedKeyOrder(const PositionalSortDescription & key_order) const
{
    SortDescription result;
    result.min_count_to_compile_sort_description = key_order.min_count_to_compile_sort_description;
    result.compile_sort_description = key_order.compile_sort_description;
    result.reserve(key_order.size());
    for (const auto & column : key_order)
        result.emplace_back(column, input_header->getByPosition(keys[column.column_number]).name);
    return result;
}

void AggregationDescription::replaceAggregateFunction(size_t aggregate, AggregateFunctionPtr function, const Names & argument_names)
{
    auto & description = aggregates[aggregate];
    description.function = std::move(function);
    if (only_merge)
        description.argument_labels = argument_names;
    else
        description.arguments = bindColumnNames(argument_names, *input_header);
}

Names AggregationDescription::getKeyNames() const
{
    return getNamesByPositions(keys, *input_header);
}

AggregateDescriptions AggregationDescription::getAggregateDescriptions() const
{
    AggregateDescriptions result;
    result.reserve(aggregates.size());
    for (const auto & aggregate : aggregates)
        result.push_back({
            .function = aggregate.function,
            .parameters = aggregate.parameters,
            .argument_names = only_merge ? aggregate.argument_labels : getNamesByPositions(aggregate.arguments, *input_header),
            .column_name = aggregate.column_name});
    return result;
}

GroupingSetsParamsList AggregationDescription::getGroupingSetsParams() const
{
    const auto key_names = getKeyNames();

    GroupingSetsParamsList result;
    result.reserve(grouping_sets.size());
    for (const auto & used_keys : grouping_sets)
    {
        auto & grouping_set = result.emplace_back();
        for (const size_t key : used_keys)
            grouping_set.used_keys.push_back(key_names[key]);
        for (size_t key = 0; key < key_names.size(); ++key)
            if (!std::ranges::contains(used_keys, key))
                grouping_set.missing_keys.push_back(key_names[key]);
    }
    return result;
}

Block AggregationDescription::getAggregatedHeader() const
{
    Block res;
    for (const size_t key : keys)
        res.insert(input_header->getByPosition(key).cloneEmpty());

    for (const auto & aggregate : aggregates)
    {
        DataTypePtr type;
        if (final)
            type = aggregate.function->getResultType();
        else if (only_merge)
            type = input_header->getByPosition(aggregate.arguments[0]).type;
        else
        {
            DataTypes argument_types;
            argument_types.reserve(aggregate.arguments.size());
            for (const size_t argument : aggregate.arguments)
                argument_types.push_back(input_header->getByPosition(argument).type);
            type = make_intrusive<DataTypeAggregateFunction>(aggregate.function, argument_types, aggregate.parameters);
        }
        res.insert({type, aggregate.column_name});
    }

    return materializeBlock(res);
}

AggregationSettings::AggregationSettings(const Aggregator::Params & params)
    : max_block_size(params.max_block_size)
    , max_rows_to_group_by(params.max_rows_to_group_by)
    , group_by_overflow_mode(params.group_by_overflow_mode)
    , shared_kept_keys_for_overflow_any(params.shared_kept_keys_for_overflow_any)
    , group_by_two_level_threshold(params.group_by_two_level_threshold)
    , group_by_two_level_threshold_bytes(params.group_by_two_level_threshold_bytes)
    , max_bytes_before_external_group_by(params.max_bytes_before_external_group_by)
    , min_bytes_before_external_group_by(params.min_bytes_before_external_group_by)
    , min_free_disk_space(params.min_free_disk_space)
    , empty_result_for_aggregation_by_empty_set(params.empty_result_for_aggregation_by_empty_set)
    , compile_aggregate_expressions(params.compile_aggregate_expressions)
    , min_count_to_compile_aggregate_expression(params.min_count_to_compile_aggregate_expression)
    , enable_prefetch(params.enable_prefetch)
    , optimize_group_by_constant_keys(params.optimize_group_by_constant_keys)
    , min_hit_rate_to_use_consecutive_keys_optimization(params.min_hit_rate_to_use_consecutive_keys_optimization)
    , stats_collecting_params(params.stats_collecting_params)
    , enable_producing_buckets_out_of_order_in_aggregation(params.enable_producing_buckets_out_of_order_in_aggregation)
    , enable_parallel_single_level_merge(params.enable_parallel_single_level_merge)
    , enable_parallel_single_level_merge_by_index(params.enable_parallel_single_level_merge_by_index)
    , enable_adaptive_aggregator(params.enable_adaptive_aggregator)
    , adaptive_aggregator_freeze_threshold(params.adaptive_aggregator_freeze_threshold)
    , adaptive_aggregator_freeze_threshold_bytes(params.adaptive_aggregator_freeze_threshold_bytes)
    , adaptive_aggregator_disable_thaw(params.adaptive_aggregator_disable_thaw)
    , adaptive_aggregator_combine_rows(params.adaptive_aggregator_combine_rows)
    , use_aggregation_memory_tracker(params.use_aggregation_memory_tracker)
    , max_threads(params.max_threads)
    , tmp_data_scope(params.tmp_data_scope)
{
}

AggregationHints::AggregationHints(const Aggregator::Params & params)
    : bucket_top_k(params.bucket_top_k)
    , threshold_top_k(params.threshold_top_k)
    , having_prefilter_op(params.having_prefilter_op)
    , having_prefilter_threshold(params.having_prefilter_threshold)
    , having_prefilter_count_index(params.having_prefilter_count_index)
    , top_k_threshold_tracker(params.top_k ? params.top_k->threshold_tracker : nullptr)
{
}

Aggregator::Params makeAggregatorParams(
    const AggregationDescription & description, const AggregationSettings & settings, const AggregationHints & hints)
{
    Aggregator::Params params(
        description.getKeyNames(),
        description.getAggregateDescriptions(),
        description.overflow_row,
        settings.max_rows_to_group_by,
        settings.group_by_overflow_mode,
        settings.group_by_two_level_threshold,
        settings.group_by_two_level_threshold_bytes,
        settings.max_bytes_before_external_group_by,
        settings.min_bytes_before_external_group_by,
        settings.empty_result_for_aggregation_by_empty_set,
        settings.tmp_data_scope,
        settings.max_threads,
        settings.min_free_disk_space,
        settings.compile_aggregate_expressions,
        settings.min_count_to_compile_aggregate_expression,
        settings.max_block_size,
        settings.enable_prefetch,
        description.only_merge,
        settings.optimize_group_by_constant_keys,
        settings.min_hit_rate_to_use_consecutive_keys_optimization,
        settings.stats_collecting_params,
        settings.enable_producing_buckets_out_of_order_in_aggregation,
        settings.enable_parallel_single_level_merge,
        settings.enable_parallel_single_level_merge_by_index,
        description.methods.enable_packed_string_keys,
        description.methods.enable_fixed_and_packed_string_keys,
        settings.enable_adaptive_aggregator,
        settings.adaptive_aggregator_freeze_threshold,
        settings.adaptive_aggregator_freeze_threshold_bytes,
        settings.adaptive_aggregator_disable_thaw,
        settings.adaptive_aggregator_combine_rows,
        settings.use_aggregation_memory_tracker);

    params.hash_version = description.methods.hash_version;
    params.shared_kept_keys_for_overflow_any = settings.shared_kept_keys_for_overflow_any;

    params.top_k = description.top_k;
    if (params.top_k)
        params.top_k->threshold_tracker = hints.top_k_threshold_tracker;

    params.bucket_top_k = hints.bucket_top_k;
    params.threshold_top_k = hints.threshold_top_k;
    params.having_prefilter_op = hints.having_prefilter_op;
    params.having_prefilter_threshold = hints.having_prefilter_threshold;
    params.having_prefilter_count_index = hints.having_prefilter_count_index;
    return params;
}

AggregationDescription makeGroupByModifierDescription(
    SharedHeader input_header, const Aggregator::Params & params, bool final, bool group_by_use_nulls)
{
    auto merging_params = params;
    merging_params.only_merge = true;
    return {std::move(input_header), merging_params, {}, final, group_by_use_nulls};
}

Aggregator::Params makeGroupByModifierParams(const AggregationDescription & description, const AggregationSettings & settings)
{
    auto params = makeAggregatorParams(description, settings, {});
    /// With `group_by_use_nulls`, `GroupByModifierTransform` makes an `Aggregator` over a finalized header. With
    /// `only_merge`, that `Aggregator` would take the finalized types as the types of the states.
    params.only_merge = false;
    return params;
}

}
