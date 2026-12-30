#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Joins.h>
#include <DataTypes/IDataType_fwd.h>
#include <Interpreters/AsofTolerance.h>
#include <Interpreters/JoinExpressionActions.h>

#include <QueryPipeline/SizeLimits.h>

#include <optional>

namespace DB
{

struct Settings;

struct SharedRuntimeFilterDescriptor
{
    String filter_key;
    /// The filter is for the equality `probe_key_name = build_key_name` of the join.
    String probe_key_name;
    String build_key_name;
    DataTypePtr common_type;
    /// The filter keeps its original type when the planner casts the join keys and updates `common_type`.
    DataTypePtr filter_type;
    /// Zero keeps the stream filter. The join Bloom filter of `grace_hash` uses this as its minimum initial allocation.
    UInt64 stream_bloom_filter_bytes_if_left_to_join = 0;
    std::optional<UInt64> probe_rows_estimate;
    std::optional<UInt64> build_rows_estimate;
    /// Estimated share of probe rows whose key value occurs on the build side.
    std::optional<Float64> estimated_pass_ratio;
    /// The filter checks the join's probe input, so the join can use its probe counts to decide whether to build it.
    bool checks_probed_rows = false;
    bool build_without_cost_check = false;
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

    std::optional<AsofTolerance> asof_tolerance = {};

    /// An expression in ON/USING clause of a JOIN statement
    VectorWithMemoryTracking<JoinActionRef> expression = {};
    /// Additional filter after join (e.g. from WHERE clause)
    /// Difference is for OUTER JOINs, where expression used to match row or return NULL
    /// but residual filter is used to filter rows after join.
    /// For INNER JOINs, residual filter is the same as expression
    VectorWithMemoryTracking<JoinActionRef> residual_filter = {};

    /// Runtime filters the join may replace under their original lookup keys.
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

/// Whether a value of the `join_algorithm` setting enables `algorithm`.
bool isJoinAlgorithmEnabled(const std::vector<JoinAlgorithm> & join_algorithms, JoinAlgorithm algorithm);

/// Subset of query settings that are relevant to join and used to configure join algorithms.
struct JoinSettings
{
    std::vector<JoinAlgorithm> join_algorithms;

    /// The block nested loop join is not one of `join_algorithms`: it executes what no algorithm can.
    bool allow_block_nested_loop_join = false;

    UInt64 max_block_size = 0;

    UInt64 max_rows_in_join = 0;
    UInt64 max_bytes_in_join = 0;
    UInt64 default_max_bytes_in_join = 0;

    UInt64 max_joined_block_size_rows = 0;
    UInt64 max_joined_block_size_bytes = 0;
    UInt64 min_joined_block_size_rows = 0;
    UInt64 min_joined_block_size_bytes = 0;
    bool joined_block_split_single_row = false;
    bool parallel_non_joined_rows_processing = false;

    OverflowMode join_overflow_mode = OverflowMode::THROW;
    bool join_any_take_last_row = false;

    /* CROSS JOIN settings */
    UInt64 cross_join_min_rows_to_compress = 0;
    UInt64 cross_join_min_bytes_to_compress = 0;

    /* Partial merge join settings */
    UInt64 partial_merge_join_left_table_buffer_bytes = 0;
    UInt64 partial_merge_join_rows_in_right_blocks = 0;
    UInt64 join_on_disk_max_files_to_merge = 0;

    /* Grace hash join settings */
    UInt64 grace_hash_join_initial_buckets = 0;
    UInt64 grace_hash_join_max_buckets = 0;

    /* Spilling hash join settings */
    UInt64 max_bytes_before_external_join = 0;
    double max_bytes_ratio_before_external_join = 0;

    /* Full sorting merge join settings */
    UInt64 max_rows_in_set_to_optimize_join = 0;
    String temporary_files_codec;
    UInt64 temporary_files_buffer_size = 0;

    /* Hash/Parallel hash join settings */
    bool collect_hash_table_stats_during_joins = false;
    UInt64 max_size_to_preallocate_for_joins = 0;
    UInt64 parallel_hash_join_threshold = 0;
    HashJoinLayout hash_join_layout = HashJoinLayout::AUTO;
    UInt64 join_output_by_rowlist_perkey_rows_threshold = 0;
    bool allow_experimental_join_right_table_sorting = false;
    UInt64 join_to_sort_minimum_perkey_rows = 0;
    UInt64 join_to_sort_maximum_table_rows = 0;
    bool allow_dynamic_type_in_join_keys = false;

    bool use_join_disjunctions_push_down = false;
    bool enable_lazy_columns_replication = false;
    bool enable_software_prefetch_in_join = false;
    HashJoinAmacMode enable_amac_in_hash_join = HashJoinAmacMode::AUTO;
    bool legacy_join_size_limits_trigger_spilling = false;
    bool use_hash_table_stats_for_join_reordering = false;
    bool enable_hash_join_row_store = false;
    Float64 min_rows_ratio_for_hash_join_row_store = 0;
    UInt64 min_string_column_bytes_for_hash_join_row_store = 0;

    bool enable_join_fixed_hash_table_conversion = false;
    bool enable_join_key_only_hash_tables = false;
    bool enable_robin_hood_hash_for_joins = false;
    bool enable_robin_hood_hash_under_memory_pressure = false;
    bool join_runtime_filter_from_fixed_hash_table = false;
    /// Deserialized join steps keep Bloom filter construction in the build streams.
    JoinRuntimeBloomFilterBuiltByJoin join_runtime_bloom_filter_built_by_join = JoinRuntimeBloomFilterBuiltByJoin::OFF;
    /// A deserialized plan without these names compares `String` keys exactly.
    bool enable_packed_string_keys_in_hash_join = false;
    UInt64 min_rows_for_packed_string_keys_in_hash_join = 0;

    /// Which statistics the join must collect for EXPLAIN ANALYZE
    JoinAnalyzeMode join_analyze_mode = JoinAnalyzeMode::None;

    /// Every limit and every optional behavior is off, and no algorithm is enabled.
    JoinSettings() = default;
    explicit JoinSettings(const Settings & query_settings, JoinAnalyzeMode join_analyze_mode_ = JoinAnalyzeMode::None);
    JoinSettings(const QueryPlanSerializationSettings & settings, UInt64 version);

    /// Whether `join_algorithms` is the built-in default of `join_algorithm`, whose algorithm the join order optimizer may
    /// choose per join. Any other list is a priority list the user chose, used as it is.
    [[nodiscard]] bool hasDefaultJoinAlgorithms() const;

    [[nodiscard]] bool isAlgorithmEnabled(JoinAlgorithm algorithm) const;

    void updatePlanSettings(QueryPlanSerializationSettings & settings, UInt64 version) const;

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
