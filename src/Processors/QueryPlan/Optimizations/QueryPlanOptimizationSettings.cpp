#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>

#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Common/getMultipleKeysFromConfig.h>
#include <Poco/Util/AbstractConfiguration.h>

#include <Interpreters/Cluster.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/Context.h>
#include <QueryPipeline/DistributedPlanExecutor.h>

#include <Common/SipHash.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <limits>
#include <string_view>
#include <Common/logger_useful.h>
#include <Common/randomSeed.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_aggregate_partitions_independently;
    extern const SettingsBool allow_limit_by_partitions_independently;
    extern const SettingsBool allow_distinct_partitions_independently;
    extern const SettingsBool allow_parallel_distinct;
    extern const SettingsBool force_distinct_partitions_independently;
    extern const SettingsBool allow_window_partitions_independently;
    extern const SettingsBool force_window_partitions_independently;
    extern const SettingsBool allow_creating_set_partitions_independently;
    extern const SettingsBool collect_hash_table_stats_during_joins;
    extern const SettingsBool collect_hash_table_stats_during_aggregation;
    extern const SettingsBool optimize_uniq_exact_radix_partitioning;
    extern const SettingsBool correlated_subqueries_use_in_memory_buffer;
    extern const SettingsBool distributed_aggregation_memory_efficient;
    extern const SettingsBool distributed_plan_force_shuffle_aggregation;
    extern const SettingsBool distributed_plan_partial_aggregation_before_shuffle;
    extern const SettingsBool exact_rows_before_limit;
    extern const SettingsBool distributed_plan_optimize_exchanges;
    extern const SettingsBool cascades_aggregation_pushdown;
    extern const SettingsBool enable_cascades_optimizer;
    extern const SettingsBool enable_full_text_index;
    extern const SettingsBool enable_join_runtime_filters;
    extern const SettingsBool enable_join_runtime_filters_index_analysis;
    extern const SettingsBool force_optimize_projection;
    extern const SettingsBool make_distributed_plan;
    extern const SettingsBool serialize_query_plan;
    extern const SettingsBool enable_group_by_top_k_optimization;
    extern const SettingsBool enable_software_prefetch_in_aggregation;
    extern const SettingsBool enable_parallel_single_level_merge;
    extern const SettingsBool enable_parallel_single_level_merge_by_index;
    extern const SettingsBool enable_packed_string_keys_in_aggregation;
    extern const SettingsBool enable_fixed_and_packed_string_keys_in_aggregation;
    extern const SettingsBool enable_adaptive_aggregator;
    extern const SettingsUInt64 adaptive_aggregator_freeze_threshold;
    extern const SettingsUInt64 adaptive_aggregator_freeze_threshold_bytes;
    extern const SettingsBool adaptive_aggregator_disable_thaw;
    extern const SettingsBool use_aggregation_memory_tracker;
    extern const SettingsBool enable_group_by_top_k_dynamic_filtering;
    extern const SettingsUInt64 group_by_top_k_optimization_observation_rows;
    extern const SettingsUInt64 distributed_group_by_top_k;
    extern const SettingsUInt64 max_rows_to_group_by;
    extern const SettingsBool group_by_top_k_optimization_shared_boundary;
    extern const SettingsBool distributed_plan_fallback_to_local_execution;
    extern const SettingsUInt64 group_by_two_level_threshold;
    extern const SettingsUInt64 group_by_two_level_threshold_bytes;
    extern const SettingsBool distributed_plan_execute_locally;
    extern const SettingsBool optimize_aggregation_in_order;
    extern const SettingsBool allow_experimental_gpu_aggregation;
    extern const SettingsBool optimize_distinct_in_order;
    extern const SettingsBool optimize_limit_by_in_order;
    extern const SettingsBool optimize_read_in_order;
    extern const SettingsBool optimize_sorting_by_input_stream_properties;
    extern const SettingsBool optimize_use_implicit_projections;
    extern const SettingsBool optimize_use_projections;
    extern const SettingsBool query_plan_aggregation_bucket_top_k;
    extern const SettingsBool query_plan_aggregation_having_prefilter;
    extern const SettingsBool query_plan_convert_any_join_to_semi_or_anti_join;
    extern const SettingsBool query_plan_convert_join_to_in;
    extern const SettingsBool query_plan_convert_outer_join_to_inner_join;
    extern const SettingsBool query_plan_convert_outer_join_to_inner_join_transitively;
    extern const SettingsBool query_plan_short_circuit_constant_false_join;
    extern const SettingsBool query_plan_direct_read_from_text_index;
    extern const SettingsBool query_plan_optimize_count_from_text_index;
    extern const SettingsBool optimize_trivial_count_query;
    extern const SettingsBool query_plan_enable_optimizations;
    extern const SettingsBool query_plan_execute_functions_after_sorting;
    extern const SettingsBool query_plan_convert_distinct_to_aggregation;
    extern const SettingsBool query_plan_filter_push_down;
    extern const SettingsBool query_plan_filter_push_down_below_limit_by;
    extern const SettingsBool query_plan_propagate_predicate_across_join;
    extern const SettingsBool query_plan_fuse_filter_into_array_join;
    extern const SettingsBool query_plan_lower_array_join_function;
    extern const SettingsBool legacy_array_join_function_nondeterministic_evaluation;
    extern const SettingsBool enable_lazy_columns_replication;
    extern const SettingsShortCircuitFunctionEvaluation short_circuit_function_evaluation;
    extern const SettingsBool query_plan_join_shard_by_pk_ranges;
    extern const SettingsBool query_plan_join_multiway_merge;
    extern const SettingsBool enable_join_seal_gated_reading;
    extern const SettingsBool query_plan_join_shard_by_partitions;
    extern const SettingsBool query_plan_lift_up_array_join;
    extern const SettingsBool query_plan_lift_up_union;
    extern const SettingsBool query_plan_merge_expressions;
    extern const SettingsBool query_plan_merge_expression_into_join;
    extern const SettingsBool query_plan_merge_filter_into_join_condition;
    extern const SettingsBool query_plan_replace_always_true_filter;
    extern const SettingsBool query_plan_merge_filters;
    extern const SettingsBool query_plan_optimize_lazy_final;
    extern const SettingsBool query_plan_optimize_lazy_materialization;
    extern const SettingsBool query_plan_optimize_lazy_materialization_for_object_storage;
    extern const SettingsBool query_plan_optimize_lazy_materialization_for_file;
    extern const SettingsBool optimize_move_to_prewhere;
    extern const SettingsBool query_plan_lazy_materialization_for_join;
    extern const SettingsBool query_plan_push_down_volume_reducing_functions;
    extern const SettingsBool optimize_prewhere_after_pushdown;
    extern const SettingsBool query_plan_push_down_limit;
    extern const SettingsBool query_plan_push_limit_by_into_sort;
    extern const SettingsBool query_plan_push_down_limit_below_limit_by;
    extern const SettingsBool query_plan_top_k_through_join;
    extern const SettingsBool query_plan_top_k_through_array_join;
    extern const SettingsBool optimize_min_max_from_files;
    extern const SettingsBoolForce query_plan_read_in_order_through_join;
    extern const SettingsBool optimize_aggregation_in_order_limit;
    extern const SettingsBool query_plan_remove_redundant_distinct;
    extern const SettingsBool query_plan_remove_redundant_sorting;
    extern const SettingsBool query_plan_use_shuffle_for_order_by_rand;
    extern const SettingsBool query_plan_remove_unused_columns;
    extern const SettingsBool query_plan_remove_unused_subcolumns;
    extern const SettingsBool query_plan_remove_unused_joins;
    extern const SettingsBool query_plan_reuse_storage_ordering_for_window_functions;
    extern const SettingsBool query_plan_split_filter;
    extern const SettingsBool query_plan_try_use_vector_search;
    extern const SettingsBool use_join_disjunctions_push_down;
    extern const SettingsBool use_query_condition_cache;
    extern const SettingsBool use_query_condition_cache_for_top_k;
    extern const SettingsBool use_query_condition_cache_for_time_conditions;
    extern const SettingsFloat query_condition_cache_time_condition_grid_factor;
    extern const SettingsBool use_skip_indexes_for_top_k;
    extern const SettingsBool use_skip_indexes_on_data_read;
    extern const SettingsBool use_skip_indexes;
    extern const SettingsBool use_top_k_dynamic_filtering;
    extern const SettingsBool use_top_k_dynamic_filtering_for_variable_length_types;
    extern const SettingsBool use_top_k_dynamic_filtering_for_single_string_sort_column;
    extern const SettingsBool vector_search_with_rescoring;
    extern const SettingsBoolAuto query_plan_join_swap_table;
    extern const SettingsDecorrelationJoinKind correlated_subqueries_default_join_kind;
    extern const SettingsDouble join_runtime_bloom_filter_max_ratio_of_set_bits;
    extern const SettingsDouble join_runtime_filter_pass_ratio_threshold_for_disabling;
    extern const SettingsJoinOrderAlgorithm query_plan_optimize_join_order_algorithm;
    extern const SettingsJoinOrderConflictDetector query_plan_optimize_join_order_conflict_detector;
    extern const SettingsBool query_plan_join_order_use_interesting_orders;
    extern const SettingsBool join_use_nulls;
    extern const SettingsUInt64 query_plan_min_columns_for_join_lazy_indexing;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsNonZeroUInt64 distributed_plan_default_shuffle_join_bucket_count;
    extern const SettingsNonZeroUInt64 max_parallel_replicas;
    extern const SettingsOverflowMode transfer_overflow_mode;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsString distributed_plan_force_exchange_kind;
    extern const SettingsString force_optimize_projection_name;
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
    extern const SettingsUInt64Auto automatic_parallel_replicas_min_bytes_per_replica;
    extern const SettingsFloat automatic_parallel_replicas_max_duplicated_read_ratio;
    extern const SettingsUInt64 automatic_parallel_replicas_max_counted_ranges;
    extern const SettingsFloat automatic_parallel_replicas_statistics_drift_ratio;
    extern const SettingsBool automatic_parallel_replicas_remember_boundary;
    extern const SettingsUInt64 automatic_parallel_replicas_undecided_retry_after_executions;
    extern const SettingsUInt64 automatic_parallel_replicas_mode;
    extern const SettingsBool automatic_parallel_replicas_ignore_thresholds;
    extern const SettingsUInt64 automatic_parallel_replicas_min_bytes_per_replica_thread;
    extern const SettingsString cluster_for_parallel_replicas;
    extern const SettingsUInt64 distributed_plan_default_reader_bucket_count;
    extern const SettingsNonZeroUInt64 distributed_plan_min_rows_per_reader;
    extern const SettingsUInt64 distributed_plan_workers_num;
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsUInt64 distributed_plan_max_rows_to_broadcast;
    extern const SettingsBool distributed_plan_read_in_order;
    extern const SettingsBool distributed_plan_prefer_replicas_over_workers;
    extern const SettingsBool distributed_plan_join_runtime_filters;
    extern const SettingsUInt64 join_runtime_bloom_filter_bytes;
    extern const SettingsUInt64 join_runtime_bloom_filter_hash_functions;
    extern const SettingsUInt64 join_runtime_filter_blocks_to_skip_before_reenabling;
    extern const SettingsUInt64 join_runtime_filter_exact_values_limit;
    extern const SettingsUInt64 join_runtime_filter_min_probe_rows;
    extern const SettingsBool join_runtime_filter_size_from_hash_table_stats;
    extern const SettingsUInt64 max_bytes_before_external_distinct;
    extern const SettingsDouble max_bytes_ratio_before_external_distinct;
    extern const SettingsUInt64 max_bytes_to_transfer;
    extern const SettingsUInt64 max_limit_for_vector_search_queries;
    extern const SettingsUInt64 max_rows_to_transfer;
    extern const SettingsUInt64 max_size_to_preallocate_for_joins;
    extern const SettingsUInt64 max_bytes_for_lazy_final;
    extern const SettingsFloat min_filtered_ratio_for_lazy_final;
    extern const SettingsFloat min_hit_rate_to_use_consecutive_keys_optimization;
    extern const SettingsUInt64 max_rows_for_lazy_final;
    extern const SettingsUInt64 query_plan_max_limit_for_lazy_materialization;
    extern const SettingsUInt64 query_plan_max_limit_for_join_lazy_indexing;
    extern const SettingsUInt64 query_plan_max_limit_for_top_k_optimization;
    extern const SettingsUInt64 query_plan_max_optimizations_to_apply;
    extern const SettingsUInt64 query_plan_optimize_join_order_limit;
    extern const SettingsUInt64 query_plan_optimize_join_order_max_searched_plans;
    extern const SettingsUInt64 query_plan_optimize_join_order_randomize;
    extern const SettingsUInt64 query_plan_max_set_size_for_projection_match;
    extern const SettingsBool enable_join_transitive_predicates;
    extern const SettingsVectorSearchFilterStrategy vector_search_filter_strategy;
    extern const SettingsBool parallel_replicas_plan_based;
}

namespace ServerSetting
{
    extern const ServerSettingsUInt64 max_entries_for_hash_table_stats;
}

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
    extern const int INVALID_SETTING_VALUE;
    extern const int SUPPORT_IS_DISABLED;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The settings that the build of the replicas plan reads and that can move where the replicas' half of the
/// plan ends, while leaving the single-replica plan as it is - so that plan's root hash, under which automatic
/// parallel replicas remembers the boundary, cannot see them.
///
/// A setting counts when its name contains one of the fragments below. The match is deliberately loose: it takes
/// whole families (parallel replicas, plan optimizations, pushdowns, reordering), so a setting added to one is
/// covered without anyone remembering this place. Precision does not matter here - a setting that does not move
/// the boundary only costs a missed cache entry, i.e. one build of the replicas plan, as without the cache.
/// Registration rule for anything outside these families: add it when the build of the replicas plan reads it (in
/// `findParallelReplicasQuery`, `buildQueryTreeForShard` or `ClusterProxy::executeQueryWithParallelReplicas`) and
/// it can change which subquery is shipped or how it is rewritten.
///
/// A setting counts only when its value differs from the declared default, so sessions left at the defaults
/// share one hash; `changes` returns the settings in declaration order, so the order they were set in does not
/// matter.
UInt64 parallelReplicasBoundarySettingsHash(const Settings & settings)
{
    static constexpr std::string_view name_fragments[] = {
        "parallel_replicas",
        "query_plan",
        "optimiz",
        "push",
        "reorder",
        "prefer_global_in_and_join",
        "distributed_product_mode",
        "enable_add_distinct_to_in_subqueries",
    };

    SipHash hash;
    for (const auto & change : settings.changes())
    {
        const std::string_view name = change.name;
        if (std::ranges::none_of(name_fragments, [&](std::string_view fragment) { return name.contains(fragment); }))
            continue;
        const auto value = Settings::valueToStringUtil(name, change.value);
        if (value == settings.getDefaultValueString(name))
            continue;
        hash.update(name);
        hash.update(value);
    }
    return hash.get64();
}

}

QueryPlanOptimizationSettings::QueryPlanOptimizationSettings(
    const Settings & from,
    UInt64 max_entries_for_hash_table_stats_,
    String initial_query_id_,
    ExpressionActionsSettings actions_settings_,
    PreparedSetsCachePtr prepared_sets_cache_)
{
    optimize_plan = from[Setting::query_plan_enable_optimizations];
    max_optimizations_to_apply = from[Setting::query_plan_max_optimizations_to_apply];

    remove_redundant_sorting = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_remove_redundant_sorting];
    use_shuffle_for_order_by_rand = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_use_shuffle_for_order_by_rand];

    lift_up_array_join = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_lift_up_array_join];
    push_down_limit = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_push_down_limit];
    aggregation_bucket_top_k = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_aggregation_bucket_top_k];
    split_filter = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_split_filter];
    merge_expressions = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_merge_expressions];
    merge_filters = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_merge_filters];
    push_limit_by_into_sort = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_push_limit_by_into_sort];
    push_down_limit_below_limit_by = from[Setting::query_plan_push_down_limit_below_limit_by];
    filter_push_down = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_filter_push_down];
    /// The filter push-down pass also runs with `filter_push_down` off, once a JOIN runtime filter has been added.
    filter_push_down_below_limit_by = from[Setting::query_plan_filter_push_down_below_limit_by];
    propagate_predicate_across_join = from[Setting::query_plan_enable_optimizations]
        && from[Setting::query_plan_propagate_predicate_across_join];
    fuse_filter_into_array_join = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_fuse_filter_into_array_join];
    /// the old evaluation is the function inside the expression
    lower_array_join_function = from[Setting::query_plan_lower_array_join_function]
        && !from[Setting::legacy_array_join_function_nondeterministic_evaluation];
    enable_lazy_columns_replication = from[Setting::enable_lazy_columns_replication];
    short_circuit_function_evaluation_disabled = from[Setting::short_circuit_function_evaluation] == ShortCircuitFunctionEvaluation::DISABLE;
    push_down_volume_reducing_functions
        = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_push_down_volume_reducing_functions];
    convert_outer_join_to_inner_join = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_convert_outer_join_to_inner_join];
    convert_outer_join_to_inner_join_transitively = convert_outer_join_to_inner_join && from[Setting::query_plan_convert_outer_join_to_inner_join_transitively];
    short_circuit_constant_false_join = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_short_circuit_constant_false_join];
    remove_unused_joins = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_remove_unused_joins];
    execute_functions_after_sorting = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_execute_functions_after_sorting];
    reuse_storage_ordering_for_window_functions = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_reuse_storage_ordering_for_window_functions];
    lift_up_union = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_lift_up_union];
    aggregate_partitions_independently = from[Setting::query_plan_enable_optimizations] && from[Setting::allow_aggregate_partitions_independently];
    remove_redundant_distinct = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_remove_redundant_distinct];
    try_use_vector_search = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_try_use_vector_search];
    convert_join_to_in = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_convert_join_to_in];
    merge_filter_into_join_condition = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_merge_filter_into_join_condition];
    replace_always_true_filter = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_replace_always_true_filter];
    merge_expression_into_join = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_merge_expression_into_join];
    convert_any_join_to_semi_or_anti_join = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_convert_any_join_to_semi_or_anti_join];
    try_use_top_k_optimization = from[Setting::use_skip_indexes_for_top_k] || from[Setting::use_top_k_dynamic_filtering];
    enable_group_by_top_k_optimization
        = from[Setting::query_plan_enable_optimizations] && from[Setting::enable_group_by_top_k_optimization];
    aggregation_having_prefilter
        = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_aggregation_having_prefilter];
    top_k_optimization_observation_rows = from[Setting::group_by_top_k_optimization_observation_rows];
    top_k_optimization_shared_boundary = from[Setting::group_by_top_k_optimization_shared_boundary];
    max_rows_to_group_by = from[Setting::max_rows_to_group_by];
    enable_group_by_top_k_dynamic_filtering = from[Setting::enable_group_by_top_k_dynamic_filtering];
    top_k_through_join = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_top_k_through_join];
    top_k_through_array_join = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_top_k_through_array_join];
    min_max_from_files = from[Setting::query_plan_enable_optimizations] && from[Setting::optimize_min_max_from_files];

    query_plan_optimize_join_order_limit = from[Setting::query_plan_optimize_join_order_limit];
    if (query_plan_optimize_join_order_limit > 64)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
            "The value of the setting `query_plan_optimize_join_order_limit` is too large: {}, "
            "maximum allowed value is 64", query_plan_optimize_join_order_limit);
    query_plan_optimize_join_order_max_searched_plans = from[Setting::query_plan_optimize_join_order_max_searched_plans];
    query_plan_optimize_join_order_randomize = from[Setting::query_plan_optimize_join_order_randomize];
    if (query_plan_optimize_join_order_randomize == 1)
    {
        /// This constructor runs once per plan construction and one query builds several plans, one per replica
        /// among them, so the seed has to come from a value that is stable across them. 0 and 1 are sentinels.
        if (initial_query_id_.empty())
            query_plan_optimize_join_order_randomize = randomSeed(); /// Internal or background plan: no query to follow.
        else
            query_plan_optimize_join_order_randomize = sipHash64(initial_query_id_);
        if (query_plan_optimize_join_order_randomize <= 1)
            query_plan_optimize_join_order_randomize = 2;
    }
    if (query_plan_optimize_join_order_randomize)
    {
        LOG_DEBUG(getLogger("QueryPlanOptimizationSettings"), "Using random seed {} for randomizing join order optimizations", query_plan_optimize_join_order_randomize);
    }
    enable_join_transitive_predicates = from[Setting::enable_join_transitive_predicates];

    join_swap_table = from[Setting::query_plan_join_swap_table].is_auto
        ? std::nullopt
        : std::make_optional(from[Setting::query_plan_join_swap_table].base);
    use_join_disjunctions_push_down = from[Setting::query_plan_enable_optimizations] && from[Setting::use_join_disjunctions_push_down];
    remove_unused_columns = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_remove_unused_columns];
    remove_unused_subcolumns = from[Setting::query_plan_enable_optimizations] && from[Setting::query_plan_remove_unused_subcolumns];

    optimize_prewhere = from[Setting::query_plan_enable_optimizations] && from[Setting::optimize_move_to_prewhere];
    optimize_prewhere_after_pushdown = optimize_prewhere && from[Setting::optimize_prewhere_after_pushdown];
    read_in_order = from[Setting::query_plan_enable_optimizations] && from[Setting::optimize_read_in_order];
    distinct_in_order = from[Setting::query_plan_enable_optimizations] && from[Setting::optimize_distinct_in_order];

    /// The aggregation runs in memory, so an explicit spill threshold requires the external `DISTINCT` path.
    /// The ratio has a nonzero default even when no threshold was requested.
    const auto & spill_ratio = from[Setting::max_bytes_ratio_before_external_distinct];
    convert_distinct_to_aggregation = from[Setting::query_plan_enable_optimizations]
        && from[Setting::query_plan_convert_distinct_to_aggregation]
        && from[Setting::max_bytes_before_external_distinct] == 0
        && (!spill_ratio.changed || spill_ratio.value == 0);

    limit_by_in_order = from[Setting::query_plan_enable_optimizations] && from[Setting::optimize_limit_by_in_order];
    limit_by_partitions_independently = from[Setting::query_plan_enable_optimizations] && from[Setting::allow_limit_by_partitions_independently];
    distinct_partitions_independently = from[Setting::query_plan_enable_optimizations] && from[Setting::allow_distinct_partitions_independently];
    parallel_distinct = from[Setting::query_plan_enable_optimizations] && from[Setting::allow_parallel_distinct];
    force_distinct_partitions_independently = from[Setting::force_distinct_partitions_independently];
    window_partitions_independently = from[Setting::query_plan_enable_optimizations] && from[Setting::allow_window_partitions_independently];
    force_window_partitions_independently = from[Setting::force_window_partitions_independently];
    creating_set_partitions_independently = from[Setting::query_plan_enable_optimizations] && from[Setting::allow_creating_set_partitions_independently];
    optimize_sorting_by_input_stream_properties = from[Setting::query_plan_enable_optimizations] && from[Setting::optimize_sorting_by_input_stream_properties];
    aggregation_in_order = from[Setting::query_plan_enable_optimizations] && from[Setting::optimize_aggregation_in_order];
    gpu_aggregation = from[Setting::allow_experimental_gpu_aggregation];
    optimize_aggregation_in_order_limit = from[Setting::query_plan_enable_optimizations] && from[Setting::optimize_aggregation_in_order_limit];
    optimize_projection = from[Setting::optimize_use_projections];
    use_query_condition_cache = from[Setting::use_query_condition_cache];
    use_query_condition_cache_for_top_k = from[Setting::use_query_condition_cache_for_top_k];
    use_query_condition_cache_for_time_conditions = from[Setting::use_query_condition_cache_for_time_conditions];
    query_condition_cache_time_condition_grid_factor = static_cast<double>(from[Setting::query_condition_cache_time_condition_grid_factor]);
    direct_read_from_text_index = from[Setting::query_plan_direct_read_from_text_index] && from[Setting::use_skip_indexes];
    /// The count optimization recovers the search query from the index read tasks that only the direct-read rewrite builds.
    /// TODO(ahmadov): extract the predicate-to-search-query analysis into a shared helper, so the count optimization works without direct read.
    query_plan_optimize_count_from_text_index = direct_read_from_text_index
        && from[Setting::query_plan_optimize_count_from_text_index]
        && from[Setting::optimize_trivial_count_query];
    enable_full_text_index = from[Setting::enable_full_text_index];
    const auto & through_join = from[Setting::query_plan_read_in_order_through_join];
    read_in_order_through_join = through_join.is_keyword ? 2 : through_join.base.value;
    /// In-memory buffer for correlated subqueries uses a non-serializable ChunkBuffer,
    /// incompatible with distributed execution. When make_distributed_plan is enabled,
    /// always use the materialization path (materializeQueryPlanReferences) instead.
    correlated_subqueries_use_in_memory_buffer = from[Setting::correlated_subqueries_use_in_memory_buffer]
        && from[Setting::correlated_subqueries_default_join_kind] == DecorrelationJoinKind::RIGHT
        && !from[Setting::make_distributed_plan];

    optimize_use_implicit_projections = optimize_projection && from[Setting::optimize_use_implicit_projections];
    force_use_projection = optimize_projection && from[Setting::force_optimize_projection];
    force_projection_name = optimize_projection ? from[Setting::force_optimize_projection_name].value : "";
    max_set_size_for_projection_match = from[Setting::query_plan_max_set_size_for_projection_match];

    make_distributed_plan = from[Setting::make_distributed_plan];
    serialize_query_plan = from[Setting::serialize_query_plan];

    /// make_distributed_plan is incompatible with parallel replicas, including the automatic
    /// heuristic: its plan switching and statistics collection interfere with the distributed plan.
    if (make_distributed_plan
        && (from[Setting::allow_experimental_parallel_reading_from_replicas] > 0
            || from[Setting::automatic_parallel_replicas_mode] != 0))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "make_distributed_plan does not support parallel replicas, "
            "disable the `enable_parallel_replicas` and `automatic_parallel_replicas_mode` settings");

    /// NOTE: projection rewrites are disabled for a distributed plan in `QueryPlan::optimize`, after
    /// the decision on whether the plan is distributed at all.
    distributed_plan_fallback_to_local_execution = from[Setting::distributed_plan_fallback_to_local_execution];
    distributed_plan_execute_locally = from[Setting::distributed_plan_execute_locally];
    distributed_plan_default_shuffle_join_bucket_count = from[Setting::distributed_plan_default_shuffle_join_bucket_count];
    distributed_plan_default_reader_bucket_count = from[Setting::distributed_plan_default_reader_bucket_count];
    distributed_plan_min_rows_per_reader = from[Setting::distributed_plan_min_rows_per_reader];
    distributed_plan_optimize_exchanges = from[Setting::distributed_plan_optimize_exchanges];
#if defined(OS_LINUX) || defined(OS_DARWIN)
    distributed_plan_force_exchange_kind = from[Setting::distributed_plan_force_exchange_kind].value;
    if (!distributed_plan_force_exchange_kind.empty()
        && distributed_plan_force_exchange_kind != "Persisted"
        && distributed_plan_force_exchange_kind != "Streaming")
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
            "Setting `distributed_plan_force_exchange_kind` must be empty, 'Persisted', or 'Streaming', got '{}'",
            distributed_plan_force_exchange_kind);
#else
    if (from[Setting::distributed_plan_force_exchange_kind].changed && from[Setting::distributed_plan_force_exchange_kind].value != "Persisted")
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Only Persisted exchange is supported");
    distributed_plan_force_exchange_kind = "Persisted";
#endif
    distributed_plan_max_rows_to_broadcast = from[Setting::distributed_plan_max_rows_to_broadcast];
    distributed_plan_read_in_order = from[Setting::distributed_plan_read_in_order];
    distributed_plan_force_shuffle_aggregation = from[Setting::distributed_plan_force_shuffle_aggregation];
    distributed_plan_partial_aggregation_before_shuffle = from[Setting::distributed_plan_partial_aggregation_before_shuffle];
    distributed_aggregation_memory_efficient = from[Setting::distributed_aggregation_memory_efficient];
    distributed_plan_prefer_replicas_over_workers = from[Setting::distributed_plan_prefer_replicas_over_workers];
    distributed_plan_join_runtime_filters = from[Setting::distributed_plan_join_runtime_filters];
    exact_rows_before_limit = from[Setting::exact_rows_before_limit];

    enable_cascades_optimizer = from[Setting::enable_cascades_optimizer];
    cascades_aggregation_pushdown = from[Setting::cascades_aggregation_pushdown];

    optimize_lazy_materialization = from[Setting::query_plan_optimize_lazy_materialization];
    optimize_lazy_materialization_for_object_storage = from[Setting::query_plan_optimize_lazy_materialization_for_object_storage];
    optimize_lazy_materialization_for_file = from[Setting::query_plan_optimize_lazy_materialization_for_file];
    lazy_materialization_for_join = from[Setting::query_plan_lazy_materialization_for_join];
    max_limit_for_lazy_materialization = from[Setting::query_plan_max_limit_for_lazy_materialization];

    optimize_lazy_final = from[Setting::query_plan_optimize_lazy_final];
    max_rows_for_lazy_final = from[Setting::max_rows_for_lazy_final];
    max_bytes_for_lazy_final = from[Setting::max_bytes_for_lazy_final];
    min_filtered_ratio_for_lazy_final = from[Setting::min_filtered_ratio_for_lazy_final];

    max_limit_for_vector_search_queries = from[Setting::max_limit_for_vector_search_queries].value;
    vector_search_with_rescoring = from[Setting::vector_search_with_rescoring];
    vector_search_filter_strategy = from[Setting::vector_search_filter_strategy].value;

    query_plan_join_shard_by_pk_ranges = from[Setting::query_plan_join_shard_by_pk_ranges].value;
    query_plan_join_multiway_merge = from[Setting::query_plan_join_multiway_merge].value;
    join_seal_gated_reading = from[Setting::enable_join_seal_gated_reading].value;
    query_plan_join_shard_by_partitions = from[Setting::query_plan_join_shard_by_partitions].value;

    network_transfer_limits = SizeLimits(from[Setting::max_rows_to_transfer], from[Setting::max_bytes_to_transfer], from[Setting::transfer_overflow_mode]);
    max_block_size = from[Setting::max_block_size];
    distinct_aggregation_settings =
    {
        .group_by_two_level_threshold = from[Setting::group_by_two_level_threshold],
        .group_by_two_level_threshold_bytes = from[Setting::group_by_two_level_threshold_bytes],
        .min_hit_rate_to_use_consecutive_keys_optimization = from[Setting::min_hit_rate_to_use_consecutive_keys_optimization],
        .enable_prefetch = from[Setting::enable_software_prefetch_in_aggregation],
        .enable_parallel_single_level_merge = from[Setting::enable_parallel_single_level_merge],
        .enable_parallel_single_level_merge_by_index = from[Setting::enable_parallel_single_level_merge_by_index],
        .enable_packed_string_keys = from[Setting::enable_packed_string_keys_in_aggregation],
        .enable_fixed_and_packed_string_keys = from[Setting::enable_fixed_and_packed_string_keys_in_aggregation],
        .enable_adaptive_aggregator = from[Setting::enable_adaptive_aggregator],
        .adaptive_aggregator_freeze_threshold = from[Setting::adaptive_aggregator_freeze_threshold],
        .adaptive_aggregator_freeze_threshold_bytes = from[Setting::adaptive_aggregator_freeze_threshold_bytes],
        .adaptive_aggregator_disable_thaw = from[Setting::adaptive_aggregator_disable_thaw],
        .use_aggregation_memory_tracker = from[Setting::use_aggregation_memory_tracker],
    };
    set_settings = FutureSetSettings(from);
    use_skip_indexes_for_top_k = from[Setting::use_skip_indexes_for_top_k];
    use_top_k_dynamic_filtering = from[Setting::use_top_k_dynamic_filtering];
    use_top_k_dynamic_filtering_for_variable_length_types = from[Setting::use_top_k_dynamic_filtering_for_variable_length_types];
    use_top_k_dynamic_filtering_for_single_string_sort_column = from[Setting::use_top_k_dynamic_filtering_for_single_string_sort_column];
    max_limit_for_top_k_optimization = from[Setting::query_plan_max_limit_for_top_k_optimization];
    use_skip_indexes_on_data_read = from[Setting::use_skip_indexes_on_data_read];
    use_skip_indexes_on_data_read_at_execution = use_skip_indexes_on_data_read;
    prepared_sets_cache = std::move(prepared_sets_cache_);

    /// These settings comes from EXPLAIN settings not query settings and outside of the scope of this class
    keep_logical_steps = false;
    is_explain = false;

    max_entries_for_hash_table_stats = max_entries_for_hash_table_stats_;
    max_size_to_preallocate_for_joins = from[Setting::max_size_to_preallocate_for_joins];
    collect_hash_table_stats_during_joins = from[Setting::collect_hash_table_stats_during_joins];
    collect_hash_table_stats_during_aggregation = from[Setting::collect_hash_table_stats_during_aggregation];
    optimize_uniq_exact_radix_partitioning = from[Setting::optimize_uniq_exact_radix_partitioning];
    initial_query_id = initial_query_id_;
    lock_acquire_timeout = std::chrono::milliseconds(from[Setting::lock_acquire_timeout].totalMilliseconds());
    actions_settings = std::move(actions_settings_);

    enable_join_runtime_filters = from[Setting::query_plan_enable_optimizations] && from[Setting::enable_join_runtime_filters];
    enable_join_runtime_filters_index_analysis = enable_join_runtime_filters && from[Setting::enable_join_runtime_filters_index_analysis];
    join_runtime_filter_exact_values_limit = from[Setting::join_runtime_filter_exact_values_limit];
    join_runtime_bloom_filter_bytes = from[Setting::join_runtime_bloom_filter_bytes];
    join_runtime_bloom_filter_hash_functions = from[Setting::join_runtime_bloom_filter_hash_functions];
    join_runtime_filter_pass_ratio_threshold_for_disabling = from[Setting::join_runtime_filter_pass_ratio_threshold_for_disabling];
    join_runtime_filter_blocks_to_skip_before_reenabling = from[Setting::join_runtime_filter_blocks_to_skip_before_reenabling];
    join_runtime_bloom_filter_max_ratio_of_set_bits = from[Setting::join_runtime_bloom_filter_max_ratio_of_set_bits];
    join_runtime_filter_min_probe_rows = from[Setting::join_runtime_filter_min_probe_rows];
    join_runtime_filter_size_from_hash_table_stats = from[Setting::join_runtime_filter_size_from_hash_table_stats];

    query_plan_optimize_join_order_algorithm = from[Setting::query_plan_optimize_join_order_algorithm];
    query_plan_optimize_join_order_conflict_detector = from[Setting::query_plan_optimize_join_order_conflict_detector];
    query_plan_join_order_use_interesting_orders = from[Setting::query_plan_join_order_use_interesting_orders];
    join_use_nulls = from[Setting::join_use_nulls];
    if (query_plan_optimize_join_order_algorithm.empty())
        query_plan_optimize_join_order_algorithm.push_back(JoinOrderAlgorithm::GREEDY); /// Use greedy by default

    min_columns_for_join_lazy_indexing = from[Setting::query_plan_enable_optimizations] ? from[Setting::query_plan_min_columns_for_join_lazy_indexing] : 0;
    max_limit_for_join_lazy_indexing = from[Setting::query_plan_max_limit_for_join_lazy_indexing];

    max_threads = from[Setting::max_threads];

    automatic_parallel_replicas_mode = Context::getAutomaticParallelReplicasMode(from);
    automatic_parallel_replicas_ignore_thresholds = from[Setting::automatic_parallel_replicas_ignore_thresholds];
    const auto & min_bytes_per_replica = from[Setting::automatic_parallel_replicas_min_bytes_per_replica];
    automatic_parallel_replicas_min_bytes_per_replica = min_bytes_per_replica.valueOr(0);
    /// What a read has to give a replica grows with the threads the replica reads with: below about this much for
    /// each of them, distributing the read costs more than it saves.
    if (min_bytes_per_replica.is_auto && !automatic_parallel_replicas_ignore_thresholds)
    {
        const size_t per_thread = from[Setting::automatic_parallel_replicas_min_bytes_per_replica_thread];
        if (common::mulOverflow(per_thread, std::max<size_t>(max_threads, 1), automatic_parallel_replicas_min_bytes_per_replica))
            automatic_parallel_replicas_min_bytes_per_replica = std::numeric_limits<size_t>::max();
    }
    automatic_parallel_replicas_max_duplicated_read_ratio = from[Setting::automatic_parallel_replicas_max_duplicated_read_ratio];
    automatic_parallel_replicas_max_counted_ranges = from[Setting::automatic_parallel_replicas_max_counted_ranges];
    automatic_parallel_replicas_statistics_drift_ratio = from[Setting::automatic_parallel_replicas_statistics_drift_ratio];
    automatic_parallel_replicas_remember_boundary = from[Setting::automatic_parallel_replicas_remember_boundary];
    automatic_parallel_replicas_undecided_retry_after_executions = from[Setting::automatic_parallel_replicas_undecided_retry_after_executions];
    /// The hash is read only when the mode is on.
    if (automatic_parallel_replicas_mode)
        parallel_replicas_boundary_settings_hash = parallelReplicasBoundarySettingsHash(from);
}

QueryPlanOptimizationSettings::QueryPlanOptimizationSettings(ContextPtr from)
    : QueryPlanOptimizationSettings(
        from->getSettingsRef(),
        from->getServerSettings()[ServerSetting::max_entries_for_hash_table_stats],
        from->getInitialQueryId(),
        ExpressionActionsSettings(from),
        from->getPreparedSetsCache())
{
    skip_forced_projection_check = from->skipsForcedProjectionCheck();
    if (from->canUseParallelReplicasOnFollower())
        distributed_group_by_top_k = from->getSettingsRef()[Setting::distributed_group_by_top_k];
    distributed_plan_local_object = from->getDistributedPlanLocalObject();
    max_parallel_replicas = from->getSettingsRef()[Setting::max_parallel_replicas];
    query_folded_constants = from->getQueryFoldedConstantsCache();
    if (auto cluster_name = from->getSettingsRef()[Setting::cluster_for_parallel_replicas].value; !cluster_name.empty())
    {
        if (auto cluster = from->tryGetCluster(cluster_name))
            if (auto nodes = cluster->getAnyShardInfo().getAllNodeCount())
                max_parallel_replicas = std::min<size_t>(nodes, max_parallel_replicas);
    }

#if defined(OS_LINUX) || defined(OS_DARWIN)
    /// Auto-select the exchange kind when it is not forced: use Streaming only when its listener will
    /// run (both the port and a listen host are configured), otherwise Persisted. This avoids planning
    /// Streaming exchanges that would connect to a listener that was never started. A forced kind and
    /// local execution (which routes exchanges through in-memory queues) are left untouched.
    if (distributed_plan_force_exchange_kind.empty() && !distributed_plan_execute_locally)
    {
        const auto & config = from->getConfigRef();
        const bool streaming_listener_configured =
            config.getUInt("distributed_query.streaming_exchange_port", 0) != 0
            && !getMultipleValuesFromConfig(config, "distributed_query", "streaming_exchange_listen_host").empty();
        distributed_plan_force_exchange_kind = streaming_listener_configured ? "Streaming" : "Persisted";
    }
#endif

    if (make_distributed_plan && !enable_cascades_optimizer && distributed_plan_default_reader_bucket_count == 0)
    {
        /// Local execution runs in-process and needs no worker provider.
        if (distributed_plan_execute_locally)
        {
            const size_t workers = from->getSettingsRef()[Setting::distributed_plan_workers_num];
            get_distributed_plan_worker_count = [workers] { return workers; };
        }
        else
        {
            get_distributed_plan_worker_count = [weak_context = ContextWeakPtr(from)]
            {
                const auto context = weak_context.lock();
                if (!context)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "The context of a distributed plan has expired");
                return getCascadesPlanningNodeCount(context);
            };
        }
    }

    /// A foreign shard scope is declined later, in `ClusterProxy::canUseParallelReplicasOnInitiator`,
    /// so it has to be declined here as well: otherwise the optimizations that only run for a local read
    /// are skipped for a read that ends up being local anyway. The check is last because it resolves a cluster.
    enable_parallel_replicas = from->canUseParallelReplicasOnInitiator()
        && from->getSettingsRef()[Setting::parallel_replicas_plan_based]
        && !ClusterProxy::hasForeignShardScope(from);
}
}
