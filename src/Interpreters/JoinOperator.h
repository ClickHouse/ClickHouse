#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Joins.h>
#include <DataTypes/IDataType_fwd.h>
#include <Interpreters/JoinExpressionActions.h>

#include <QueryPipeline/SizeLimits.h>

#include <optional>

namespace DB
{

struct Settings;

struct SharedRuntimeFilterDescriptor
{
    String filter_key;
    String build_key_name;
    DataTypePtr common_type;
    /// The type of the values in the filter. Unlike `common_type`, it does not follow the casts of the join keys.
    DataTypePtr filter_type;
    /// For `join_runtime_bloom_filter_lazy`: the bytes of the Bloom filter that each build stream allocates, and whether it
    /// sets at most the allowed share of its bits for the keys expected on the build side, see `streamBloomFilter`. A join
    /// leaves such a filter to the streams.
    UInt64 stream_bloom_filter_bytes = 0;
    bool stream_bloom_filter_fits_expected_keys = false;
    /// The planner's estimates of the rows of the two sides, for `join_runtime_bloom_filter_lazy`.
    std::optional<UInt64> probe_rows_estimate;
    std::optional<UInt64> build_rows_estimate;
};

struct JoinOperator
{
    /// The type of join (e.g., INNER, LEFT, RIGHT, FULL)
    JoinKind kind;

    /// The strictness of the join (e.g., ALL, ANY, SEMI, ANTI)
    JoinStrictness strictness;

    /// The locality of the join (e.g., LOCAL, GLOBAL)
    JoinLocality locality;

    /// The set operation (`INTERSECT` or `EXCEPT`) this join executes on all columns of its inputs, compared with `<=>`.
    /// The join removes duplicate rows itself.
    JoinSetOperation set_operation = JoinSetOperation::None;

    /// An expression in ON/USING clause of a JOIN statement
    VectorWithMemoryTracking<JoinActionRef> expression = {};
    /// Additional filter after join (e.g. from WHERE clause)
    /// Difference is for OUTER JOINs, where expression used to match row or return NULL
    /// but residual filter is used to filter rows after join.
    /// For INNER JOINs, residual filter is the same as expression
    VectorWithMemoryTracking<JoinActionRef> residual_filter = {};

    /// Runtime filters that `HashJoin` may replace with a filter built from its hash table: a shared `FixedHashMap` runtime
    /// filter, or a Bloom filter with `join_runtime_bloom_filter_lazy`. Set by the `joinRuntimeFilter` optimizer pass.
    VectorWithMemoryTracking<SharedRuntimeFilterDescriptor> shared_runtime_filter_descriptors = {};

    explicit JoinOperator(
        JoinKind kind_ = JoinKind::Cross,
        JoinStrictness strictness_ = JoinStrictness::All,
        JoinLocality locality_ = JoinLocality::Unspecified,
        VectorWithMemoryTracking<JoinActionRef> expression_ = {})
        : kind(kind_)
        , strictness(strictness_)
        , locality(locality_)
        , expression(std::move(expression_))
    {}

    void serialize(WriteBuffer & out, const ActionsDAG * actions_dag_, UInt64 step_version) const;
    static JoinOperator deserialize(ReadBuffer & in, JoinExpressionActions & expression_actions, UInt64 step_version);

    [[nodiscard]] String dump() const;
};


String toString(const JoinActionRef & node);

struct QueryPlanSerializationSettings;

/// Subset of query settings that are relevant to join and used to configure join algorithms.
struct JoinSettings
{
    std::vector<JoinAlgorithm> join_algorithms;

    /// The block nested loop join is not one of `join_algorithms`: it executes what no algorithm can.
    bool allow_block_nested_loop_join;

    UInt64 max_block_size;

    UInt64 max_rows_in_join;
    UInt64 max_bytes_in_join;
    UInt64 default_max_bytes_in_join;

    UInt64 max_joined_block_size_rows;
    UInt64 max_joined_block_size_bytes;
    UInt64 min_joined_block_size_rows;
    UInt64 min_joined_block_size_bytes;
    bool joined_block_split_single_row;
    bool parallel_non_joined_rows_processing;

    OverflowMode join_overflow_mode;
    bool join_any_take_last_row;

    /* CROSS JOIN settings */
    UInt64 cross_join_min_rows_to_compress;
    UInt64 cross_join_min_bytes_to_compress;

    /* Partial merge join settings */
    UInt64 partial_merge_join_left_table_buffer_bytes;
    UInt64 partial_merge_join_rows_in_right_blocks;
    UInt64 join_on_disk_max_files_to_merge;

    /* Grace hash join settings */
    UInt64 grace_hash_join_initial_buckets;
    UInt64 grace_hash_join_max_buckets;

    /* Spilling hash join settings */
    UInt64 max_bytes_before_external_join = 0;
    double max_bytes_ratio_before_external_join = 0;

    /* Full sorting merge join settings */
    UInt64 max_rows_in_set_to_optimize_join;
    String temporary_files_codec;
    UInt64 temporary_files_buffer_size;

    /* Hash/Parallel hash join settings */
    bool collect_hash_table_stats_during_joins;
    UInt64 max_size_to_preallocate_for_joins;
    UInt64 parallel_hash_join_threshold;
    HashJoinLayout hash_join_layout;
    UInt64 join_output_by_rowlist_perkey_rows_threshold;
    bool allow_experimental_join_right_table_sorting;
    UInt64 join_to_sort_minimum_perkey_rows;
    UInt64 join_to_sort_maximum_table_rows;
    bool allow_dynamic_type_in_join_keys;

    bool use_join_disjunctions_push_down;
    bool enable_lazy_columns_replication;
    bool enable_software_prefetch_in_join;
    bool legacy_join_size_limits_trigger_spilling;
    bool use_hash_table_stats_for_join_reordering;
    bool enable_hash_join_row_store;
    Float64 min_rows_ratio_for_hash_join_row_store;
    UInt64 min_string_column_bytes_for_hash_join_row_store;

    bool enable_join_fixed_hash_table_conversion;
    bool enable_join_key_only_hash_tables;
    bool enable_robin_hood_hash_for_joins;
    bool enable_robin_hood_hash_under_memory_pressure;
    bool join_runtime_filter_from_fixed_hash_table;
    /// Not serialized: a step taken over the wire gets `false`, so its build streams build the Bloom filters.
    bool join_runtime_bloom_filter_lazy = false;
    /// A deserialized plan without these names compares `String` keys exactly.
    bool enable_packed_string_keys_in_hash_join;
    UInt64 min_rows_for_packed_string_keys_in_hash_join;

    /// Which statistics the join must collect for EXPLAIN ANALYZE
    JoinAnalyzeMode join_analyze_mode = JoinAnalyzeMode::None;

    explicit JoinSettings(const Settings & query_settings, JoinAnalyzeMode join_analyze_mode_ = JoinAnalyzeMode::None);
    JoinSettings(const QueryPlanSerializationSettings & settings, UInt64 version);

    /// Whether `join_algorithms` is the built-in default of `join_algorithm`, whose algorithm the join order optimizer may
    /// choose per join. Any other list is a priority list the user chose, used as it is.
    [[nodiscard]] bool hasDefaultJoinAlgorithms() const;

    /// `join_operator` is the step the settings are serialized for: whether a downgraded plan can be
    /// handed to an older peer depends on which algorithm of the preference list that step reaches.
    void updatePlanSettings(QueryPlanSerializationSettings & settings, UInt64 version, const JoinOperator & join_operator) const;

    /// Whether these settings make `join_operator` behave differently from a peer that still treats
    /// `max_rows_in_join` / `max_bytes_in_join` as the spill trigger, and still runs `grace_hash`
    /// without a spill threshold. Such a plan must not be serialized for a peer that predates
    /// `legacy_join_size_limits_trigger_spilling`. Only a `grace_hash` that this step reaches counts:
    /// `join_algorithm` is an ordered preference list, and an entry before it that produces a join for
    /// this step - always for the hash family, for the kind and strictness of a plain equi-join for the
    /// merge algorithms - is what both sides run instead. Where the step's `ON` clause could make an
    /// earlier merge algorithm decline it, the answer stays on the safe side and the plan is refused.
    /// The size limits count only where the older peer spills on them: a hash-family entry the step
    /// reaches, with a spill threshold, for a step `grace_hash` can run. Elsewhere - no threshold, a step
    /// `GraceHashJoin` declines, a merge algorithm, a CROSS join - they are hard caps on both sides.
    [[nodiscard]] bool spillBehaviorDiffersFromLegacy(const JoinOperator & join_operator) const;

    /// Returns the effective threshold for converting a hash join into a grace hash join (spilling to disk),
    /// combining the absolute `max_bytes_before_external_join` and the ratio `max_bytes_ratio_before_external_join`
    /// (the smaller of the two applies). Returns 0 if neither is set, meaning no automatic spilling.
    static UInt64 getMaxBytesBeforeExternalJoin(UInt64 max_bytes_before_external_join, double max_bytes_ratio_before_external_join);

    /// Whether `grace_hash` in `join_algorithms` is an algorithm the join pickers run on every node rather than
    /// pass over for the next entry of the preference list: in legacy mode, with an absolute spill threshold, or
    /// listed alone (and then refused with a message if it has no threshold). A threshold given only by
    /// `max_bytes_ratio_before_external_join` does not count: every server resolves it against its own memory
    /// limits, and one without them resolves it to 0, so the answer here would depend on the node.
    /// Neither does `grace_hash` on a server without temporary storage (`tmp_path` / `tmp_policy`): there the
    /// join pickers refuse it instead of passing it over.
    [[nodiscard]] bool canRunGraceHash() const;

    /// Combines the stored raw absolute and ratio settings using local memory limits.
    /// Recomputed on every executor so distributed queries pick up per-node memory.
    [[nodiscard]] UInt64 getEffectiveMaxBytesBeforeExternalJoin() const
    {
        return getMaxBytesBeforeExternalJoin(max_bytes_before_external_join, max_bytes_ratio_before_external_join);
    }

    bool operator==(const JoinSettings & other) const = default;
};


}
