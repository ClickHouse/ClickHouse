#include <Processors/QueryPlan/AggregationDescription.h>

#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteHelpers.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Common/Exception.h>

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
    const Aggregator::Params & params, GroupingSetsParamsList grouping_sets_, bool final_, bool group_by_use_nulls_)
    : keys(params.keys)
    , grouping_sets(std::move(grouping_sets_))
    , aggregates(params.aggregates)
    , final(final_)
    , only_merge(params.only_merge)
    , overflow_row(params.overflow_row)
    , group_by_use_nulls(group_by_use_nulls_)
    , top_k(params.top_k)
    , methods(aggregationMethodsOf(params))
{
    if (top_k)
        top_k->threshold_tracker = nullptr;
}

Block AggregationDescription::getAggregatedHeader(const Block & input_header) const
{
    return Aggregator::Params::getHeader(input_header, only_merge, keys, aggregates, final);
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

}
