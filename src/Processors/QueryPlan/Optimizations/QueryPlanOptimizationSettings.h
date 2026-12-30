#pragma once

#include <Core/Joins.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/SettingsEnums.h>
#include <Common/Logger_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/ExpressionActionsSettings.h>
#include <Interpreters/FutureSetSettings.h>
#include <QueryPipeline/SizeLimits.h>

#include <chrono>
#include <cstddef>
#include <functional>
#include <memory>

namespace DB
{

struct Settings;

class PreparedSetsCache;
using PreparedSetsCachePtr = std::shared_ptr<PreparedSetsCache>;

struct BuiltSetsByHash;
using BuiltSetsByHashPtr = std::shared_ptr<BuiltSetsByHash>;

class QueryPlan;
class ReadFromMergeTree;

struct DistributedPlanLocalObject;
class QueryFoldedConstantsCache;

struct TableOccurrences;

/// The read of the single-node plan that a read of the plan with parallel replicas stands for, or nullptr.
using FindSingleNodeRead = std::function<const ReadFromMergeTree *(const ReadFromMergeTree &)>;
/// `FindSingleNodeRead` before the builder of the plan with parallel replicas binds it the tables of both query trees,
/// the single-node one first (`collectTableOccurrences`).
using FindSingleNodeReadByOccurrence = std::function<const ReadFromMergeTree *(
    const std::shared_ptr<const TableOccurrences> &, const std::shared_ptr<const TableOccurrences> &, const ReadFromMergeTree &)>;

/// What the builder of the plan with parallel replicas for automatic parallel replicas produced. When
/// it built nothing, `skip_reason` says which kind of reason stopped it, so that the optimization can
/// count it; the builder logs the specific reason itself.
struct PlanWithParallelReplicas
{
    enum class SkipReason : uint8_t
    {
        None,
        /// The settings rule parallel replicas out.
        Settings,
        /// The query cannot be read with parallel replicas.
        QueryShape,
    };

    std::unique_ptr<QueryPlan> plan;
    SkipReason skip_reason = SkipReason::None;
    /// The tables of the single-node query tree and of the tree `plan` was built from (`collectTableOccurrences`),
    /// which tell apart the reads of a table read more than once.
    std::shared_ptr<const TableOccurrences> single_node_table_occurrences = nullptr;
    std::shared_ptr<const TableOccurrences> replicas_table_occurrences = nullptr;
};

using QueryPlanWithParallelReplicasBuilder
    = std::function<PlanWithParallelReplicas(const BuiltSetsByHashPtr &, const FindSingleNodeReadByOccurrence &, const LoggerPtr &)>;

struct QueryPlanOptimizationSettings
{
    QueryPlanOptimizationSettings(
        const Settings & from,
        UInt64 max_entries_for_hash_table_stats_,
        const String & initial_query_id_,
        ExpressionActionsSettings actions_settings_,
        PreparedSetsCachePtr prepared_sets_cache_);

    explicit QueryPlanOptimizationSettings(ContextPtr from);

    void keepOnlyExplicitlyEnabled(const Settings & from);

    /// Allows to globally disable all plan-level optimizations.
    /// Note: Even if set to 'true', individual optimizations may still be disabled via below settings.
    bool optimize_plan;

    /// If not zero, throw if too many optimizations were applied to query plan.
    /// It helps to avoid infinite optimization loop.
    size_t max_optimizations_to_apply;

    /// ------------------------------------------------------
    /// Enable/disable plan-level optimizations

    /// --- Zero-pass optimizations (Processors/QueryPlan/QueryPlan.cpp)
    bool remove_redundant_sorting;

    /// Execute `ORDER BY rand()` by `ShuffleStep` instead of `SortingStep` (at the end of the second pass).
    bool use_shuffle_for_order_by_rand;

    /// --- First-pass optimizations
    bool lift_up_array_join;
    bool push_down_limit;
    bool aggregation_bucket_top_k;
    bool split_filter;
    bool merge_expressions;
    bool merge_filters;
    bool simplify_nested_functions;
    bool filter_push_down;
    bool filter_push_down_below_limit_by;
    bool propagate_predicate_across_join;
    bool fuse_filter_into_array_join;
    bool lower_array_join_function;
    bool enable_lazy_columns_replication;
    bool short_circuit_function_evaluation_disabled;
    bool push_down_volume_reducing_functions;
    bool push_down_expressions_below_window;
    bool convert_outer_join_to_inner_join;
    bool convert_outer_join_to_inner_join_transitively;
    bool short_circuit_constant_false_join;
    bool remove_unused_joins;
    bool execute_functions_after_sorting;
    bool reuse_storage_ordering_for_window_functions;
    bool lift_up_union;
    bool aggregate_partitions_independently;
    bool limit_by_partitions_independently;
    bool distinct_partitions_independently;
    bool parallel_distinct;
    bool force_distinct_partitions_independently;
    bool window_partitions_independently;
    bool force_window_partitions_independently;
    bool creating_set_partitions_independently;
    bool remove_redundant_distinct;
    bool convert_uniq_to_count;
    bool try_use_vector_search;
    bool convert_join_to_in;
    bool merge_filter_into_join_condition;
    bool replace_always_true_filter;
    bool merge_expression_into_join;
    bool use_join_disjunctions_push_down;
    bool convert_any_join_to_semi_or_anti_join;
    bool try_use_top_k_optimization;
    bool top_k_through_join;
    bool top_k_through_array_join;
    bool min_max_from_files;
    bool remove_unused_columns;
    bool remove_unused_subcolumns;
    bool enable_group_by_top_k_optimization;
    bool enable_group_by_top_k_dynamic_filtering;
    bool aggregation_having_prefilter;
    UInt64 top_k_optimization_observation_rows = 65536;
    bool top_k_optimization_shared_boundary = true;
    /// The `distributed_group_by_top_k` of the initiator, on a parallel replicas follower only.
    UInt64 distributed_group_by_top_k = 0;
    UInt64 max_rows_to_group_by = 0;

    /// If we can swap probe/build tables in join
    /// true/false - always/never swap
    /// nullopt - swap if it's beneficial
    std::optional<bool> join_swap_table;
    /// Maximum number of tables in query graph to reorder
    UInt64 query_plan_optimize_join_order_limit;
    /// Maximum number of partial plans to enumerate before falling back to the next algorithm
    UInt64 query_plan_optimize_join_order_max_searched_plans;
    /// When non-zero, randomize statistics for join reordering using this value as seed
    UInt64 query_plan_optimize_join_order_randomize = 0;
    /// Conflict detector deciding join reordering validity in the DPsub algorithm, instead of the
    /// default per-relation ON-clause restriction. CD-A is correct but incomplete; CD-C is correct
    /// and complete.
    JoinOrderConflictDetector query_plan_optimize_join_order_conflict_detector = JoinOrderConflictDetector::NONE;
    /// DPsub chooses between hash and sort-merge joins using the sort order of the inputs.
    bool query_plan_join_order_use_interesting_orders = true;

    /// Whether unmatched outer-join rows are padded with real SQL NULLs (true) rather than type
    /// defaults (false). The conflict detectors' null-rejection analysis only
    /// unlocks reorderings when the padded value is actually NULL, so with
    /// `join_use_nulls = 0` no relation is treated as null-rejecting.
    bool join_use_nulls = false;

    /// Infer transitive equi-join predicates (e.g., A.x=B.x AND B.x=C.x implies A.x=C.x)
    bool enable_join_transitive_predicates = false;

    /// --- Second-pass optimizations
    bool optimize_prewhere;
    bool read_in_order;
    bool distinct_in_order;
    bool limit_by_in_order;
    bool optimize_sorting_by_input_stream_properties;
    bool aggregation_in_order;
    /// `allow_experimental_gpu_aggregation`: an aggregation over a `MergeTree` table is read and computed on the device.
    bool gpu_aggregation = false;
    bool optimize_projection;
    bool use_query_condition_cache;
    bool use_query_condition_cache_for_top_k;
    bool use_query_condition_cache_for_time_conditions;
    double query_condition_cache_time_condition_grid_factor;
    /// 0 - off, 1 - on, 2 - on even when the parts have no virtual rows (`force`).
    UInt64 read_in_order_through_join;
    bool optimize_aggregation_in_order_limit;
    bool correlated_subqueries_use_in_memory_buffer;
    /// Whether a distributed plan can keep the result of a common subplan in temporary files, in place of the
    /// in-memory buffer. It needs Cascades, and the storage for temporary files unless the plan is executed locally.
    bool distributed_plan_can_share_subplan_results = false;
    bool push_limit_by_into_sort;
    bool push_down_limit_below_limit_by;

    /// --- Third-pass optimizations (Processors/QueryPlan/QueryPlan.cpp)
    bool build_sets = true; /// this one doesn't have a corresponding setting
    bool materialize_ctes = true; /// this one doesn't have a corresponding setting
    bool query_plan_join_shard_by_pk_ranges;
    bool query_plan_join_multiway_merge;
    bool join_seal_gated_reading;
    bool query_plan_join_shard_by_partitions;

    bool enable_cascades_optimizer = false;
    bool cascades_aggregation_pushdown = true;
    bool cascades_distinct_aggregation_split = true;

    bool make_distributed_plan = false;
    /// The query's record of resolved server-local objects (dictionaries, `Join` tables, ...): a live pointer to the
    /// query context's, read by the fallback decision. Null outside a query.
    std::shared_ptr<const DistributedPlanLocalObject> distributed_plan_local_object;
    /// The query a distributed plan runs as a part of. Not always the query of the current thread:
    /// e.g. the background work of `BACKUP ... ASYNC` runs on the thread group of the request.
    ContextWeakPtr distributed_plan_query_context;
    bool serialize_query_plan = false;
    bool distributed_plan_execute_locally = false;  /// Run all distributed plan tasks locally (debugging)
    UInt64 distributed_execution_formats_version = 0;
    bool distributed_plan_single_stage = false;  /// For debugging purposes: force distributed plan to be single-stage
    bool distributed_plan_fallback_to_local_execution
        = true; /// Fall back to local execution instead of throwing when the plan cannot be distributed
    UInt64 distributed_plan_default_shuffle_join_bucket_count = 8;
    UInt64 distributed_plan_default_reader_bucket_count = 0; /// Bucket count for read steps in distributed query plan, 0 - automatic
    UInt64 distributed_plan_min_rows_per_reader = 1000000; /// Minimum rows per read task for the automatic bucket count
    /// Workers the plan runs on, caps the automatic bucket count; 0 - unknown. Resolved only when a read is
    /// distributed, after the decision to fall back to local execution.
    std::function<size_t()> get_distributed_plan_worker_count;
    bool distributed_plan_optimize_exchanges = true; /// Removes unnecessary exchanges in distributed query plan
    String distributed_plan_force_exchange_kind; /// Force exchange kind for all exchanges in distributed query plan
    UInt64 distributed_plan_max_rows_to_broadcast = 20000; /// Max number of rows to broadcast in distributed query plan
    bool distributed_plan_read_in_order = false; /// Allow read-in-order for ORDER BY in a distributed plan
    bool distributed_plan_force_shuffle_aggregation = false; /// Force Shuffle strategy instead of PartialAggregation + Merge for distributed aggregation
    bool distributed_plan_partial_aggregation_before_shuffle = true; /// Shuffle partial aggregation states instead of input rows
    bool distributed_aggregation_memory_efficient = true; /// Is the memory-saving mode of distributed aggregation enabled
    bool distributed_plan_prefer_replicas_over_workers = false; /// Use ReadFromMergeTree with catalog access over ReadFromMergeTreeAtWorker
    bool distributed_plan_join_runtime_filters = false; /// Send join runtime filters between stages of a distributed query plan
    bool exact_rows_before_limit = false; /// LIMIT must read its input to the end so rows_before_limit_at_least is exact

    /// Sort limits and spill thresholds of the query this plan belongs to. A sort added during
    /// optimization must take them from here, because a subquery is planned while the thread still
    /// carries the enclosing query's context. `max_bytes_ratio_before_external_sort` is a raw ratio:
    /// resolving it against available memory can reject the value, so that stays with the sort.
    SizeLimits sort_size_limits;
    UInt64 max_bytes_before_remerge_sort = 0;
    float remerge_sort_lowered_memory_bytes_ratio = 0;
    double max_bytes_ratio_before_external_sort = 0.;
    UInt64 max_bytes_before_external_sort = 0;
    UInt64 min_bytes_before_external_sort = 0;
    UInt64 max_external_merge_fan_in = 0;
    UInt64 min_free_disk_space_for_temporary_data = 0;
    UInt64 prefer_external_sort_block_bytes = 0;
    bool read_in_order_use_virtual_row_per_block = false;
    bool read_in_order_use_buffering = false;
    UInt64 read_in_order_max_bytes_to_prefetch = 0;
    String temporary_files_codec;
    UInt64 temporary_files_buffer_size = 0;

    /// ------------------------------------------------------

    /// Other settings related to plan-level optimizations

    size_t max_step_description_length = 0;

    size_t max_block_size = 0;

    bool optimize_use_implicit_projections;
    bool force_use_projection;
    /// `EXPLAIN WHATIF` plans cannot see the projections that it weighs, so a forced projection must not fail them
    bool skip_forced_projection_check = false;
    /// The plan is hidden from the user, so an exception must not name its projections.
    bool hide_projection_reject_reasons = false;
    String force_projection_name;

    /// Bounds the cost of content-hashing IN-clause sets in projection matchers (today: aggregate
    /// projection). Sets larger than this are treated as non-matching. Zero disables content-hash
    /// comparison for IN-clause sets entirely (projection match never succeeds for nodes
    /// containing such sets).
    size_t max_set_size_for_projection_match = 0;

    /// If lazy materialization optimisation is enabled
    bool optimize_lazy_materialization = false;
    bool optimize_lazy_materialization_for_object_storage = false;
    bool optimize_lazy_materialization_for_file = false;
    bool lazy_materialization_for_join = false;
    bool lazy_materialization_with_ties = false;
    size_t max_limit_for_lazy_materialization = 0;

    /// If lazy FINAL optimization for ReplacingMergeTree is enabled
    bool optimize_lazy_final = false;
    size_t max_rows_for_lazy_final = 0;
    size_t max_bytes_for_lazy_final = 0;
    float min_filtered_ratio_for_lazy_final = 0;

    /// Vector-search-related settings
    size_t max_limit_for_vector_search_queries;
    bool vector_search_with_rescoring;
    VectorSearchFilterStrategy vector_search_filter_strategy;

    /// If full text search using index in payload is enabled.
    bool direct_read_from_text_index;
    bool query_plan_optimize_count_from_text_index;

    bool use_skip_indexes_for_top_k;
    bool use_top_k_dynamic_filtering;
    bool use_top_k_dynamic_filtering_for_variable_length_types;
    bool use_top_k_dynamic_filtering_for_single_string_sort_column;
    bool use_skip_indexes_on_data_read;
    /// `use_skip_indexes_on_data_read` of the query as it runs: `EXPLAIN` turns the setting off for its own planning.
    bool use_skip_indexes_on_data_read_at_execution;
    size_t max_limit_for_top_k_optimization = 0;

    /// Setting needed for Sets (JOIN -> IN optimization)

    SizeLimits network_transfer_limits;
    FutureSetSettings set_settings;
    PreparedSetsCachePtr prepared_sets_cache;

    /// This is needed for conversion JoinLogical -> Join

    UInt64 max_entries_for_hash_table_stats;
    UInt64 max_size_to_preallocate_for_joins;
    bool collect_hash_table_stats_during_joins;
    bool collect_hash_table_stats_during_aggregation;
    bool optimize_uniq_exact_radix_partitioning;
    String initial_query_id;
    std::chrono::milliseconds lock_acquire_timeout{};
    ExpressionActionsSettings actions_settings;

    /// JOIN runtime filter settings
    bool enable_join_runtime_filters = false; /// Filter left side by set of JOIN keys collected from the right side at runtime
    bool enable_join_runtime_filters_index_analysis = false; /// Filter left side using pk/skip indexes
    UInt64 join_runtime_filter_exact_values_limit = 0;
    UInt64 join_runtime_bloom_filter_bytes = 0;
    UInt64 join_runtime_bloom_filter_hash_functions = 0;
    Float64 join_runtime_filter_pass_ratio_threshold_for_disabling = 0.7;
    UInt64 join_runtime_filter_blocks_to_skip_before_reenabling = 30;
    Float64 join_runtime_bloom_filter_max_ratio_of_set_bits = 0.7;
    UInt64 join_runtime_filter_min_probe_rows = 1000;
    bool join_runtime_filter_size_from_hash_table_stats = false;

    std::vector<JoinOrderAlgorithm> query_plan_optimize_join_order_algorithm; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- assigned from `SettingFieldMultiEnum`, which converts only to std::vector

    size_t min_columns_for_join_lazy_indexing = 0;
    size_t max_limit_for_join_lazy_indexing = 0;

    /// Please, avoid using this
    ///
    /// We should not have the number of threads in query plan.
    /// The information about threads should be available only at the moment we build pipeline.
    /// Currently, it is used by HashJoin: it requires the number of threads in ctor.
    /// It should be relativaly simple to fix, but I will do it later.
    size_t max_threads;

    size_t max_parallel_replicas = 1;
    size_t automatic_parallel_replicas_mode;
    /// Testing only: ignore what otherwise decides a small read before the cost model is consulted, the requirement
    /// of a read task for every thread of every replica and the automatic
    /// `automatic_parallel_replicas_min_bytes_per_replica`. A threshold set explicitly still applies.
    bool automatic_parallel_replicas_ignore_thresholds;
    /// The threshold in force, 0 if there is none. The automatic one is
    /// `automatic_parallel_replicas_min_bytes_per_replica_thread` for each of `max_threads`.
    size_t automatic_parallel_replicas_min_bytes_per_replica;
    float automatic_parallel_replicas_max_duplicated_read_ratio;
    size_t automatic_parallel_replicas_max_counted_ranges;
    float automatic_parallel_replicas_statistics_drift_ratio;
    bool automatic_parallel_replicas_remember_boundary = true;
    UInt64 automatic_parallel_replicas_undecided_retry_after_executions = 0;
    /// Folded into the key under which automatic parallel replicas remembers the boundary of the single-replica
    /// plan; see `parallelReplicasBoundarySettingsHash`.
    UInt64 parallel_replicas_boundary_settings_hash = 0;
    /// What the query folded its non-deterministic constants from, for the keys of the statistics automatic
    /// parallel replicas collect (see `QueryFoldedConstantsCache::recordSource`). Null unless they consider the query.
    std::shared_ptr<const QueryFoldedConstantsCache> query_folded_constants;

    bool query_plan_optimize_primary_key = true;

    bool keep_logical_steps;

    bool is_explain;

    /// Assigns a unique id to each join cluster during reordering so EXPLAIN ANALYZE scopes actual cost
    /// per cluster like the optimizer scopes the estimated cost
    mutable UInt64 join_reorder_next_cluster_id = 0;

    /// Takes the sets the single-node plan already filled, so the probe plan can adopt them instead
    /// of re-running the same subqueries, the reads of the single-node plan, and the logger to say why
    /// it could not build a plan on.
    QueryPlanWithParallelReplicasBuilder query_plan_with_parallel_replicas_builder;

    /// Set only while the probe plan of automatic parallel replicas is optimized. That plan is optimized without
    /// `query_plan_optimize_primary_key`, so its reads have no index conditions, and direct read from a text
    /// index takes them from the single-node read instead: building them would execute the `IN` subqueries
    /// the probe plan could not adopt.
    FindSingleNodeRead find_single_node_read;

    bool enable_parallel_replicas = false;
};

}
