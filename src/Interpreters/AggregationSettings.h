#pragma once

#include <Core/Types.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <QueryPipeline/SizeLimits.h>

namespace DB
{

/// The version of the hashes of the aggregation methods. The hash of a key numbers the two-level buckets, so all
/// processes of a distributed query must use the same version. A serialized `Aggregating` or `MergingAggregated` step
/// carries it (see `DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_HASH_VERSION`). A new version is a
/// change of a method choice, of a hash function or of the bits that make the bucket number. The values are written
/// in serialized query plans: never change them.
enum class AggregationHashVersion : UInt8
{
    /// The methods of fixed-width keys and one `String` key do not take nullable keys. A nullable key uses a serialized
    /// method (see `AggregatedDataVariants::serializedMethodOfKeysAndPackedString`).
    Initial = 0,
    /// These methods take nullable keys, with a byte of null flags.
    NullableKeysAndPackedString = 1,

    Latest = NullableKeysAndPackedString,
};

/// The inputs of the choice of the aggregation method other than the types of the keys. The methods hash keys
/// differently, so all participants of a distributed query must agree on these values for the exchange of two-level
/// buckets to be correct. That is why they also matter for an aggregation that only merges (`convertBlockToTwoLevel`).
/// The bytes of `Aggregating` from version 2 and of `MergingAggregated` from version 1 carry them (see
/// `DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_HASH_VERSION`).
struct AggregationMethods
{
    AggregationHashVersion hash_version = AggregationHashVersion::Latest;

    /// Use the `PackedStringRef`-based hash table for a single non-nullable `String` key (`key_packed_string`).
    /// If false, use the legacy `StringHashTable`-based method (`key_string`).
    bool enable_packed_string_keys = true;

    /// Use the `KeysAndPackedStringHashTable`-based hash tables for fixed-width keys and one `String` key
    /// (`keys32_packed_string`, `keys64_packed_string`, `keys128_packed_string`). If false, use a serialized method
    /// (see `AggregatedDataVariants::serializedMethodOfKeysAndPackedString`).
    bool enable_fixed_and_packed_string_keys = true;
};

/// How to aggregate: the limits and the switches of the user. A serialized plan carries them as plan settings.
struct AggregationSettings
{
    size_t max_block_size = 0;

    /// The settings of approximate calculation of GROUP BY.
    size_t max_rows_to_group_by = 0;
    OverflowMode group_by_overflow_mode = OverflowMode::THROW;
    /// With `group_by_overflow_mode = ANY`: once any aggregation stream exceeds
    /// `max_rows_to_group_by`, freeze a single shared set of exactly `max_rows_to_group_by`
    /// kept keys and restrict every parallel stream to that set, so that the aggregate values
    /// of the returned keys stay exact. Without it the cutoff is per-stream: a key kept by one
    /// stream and rejected by another loses the other stream's rows and comes out of the merge
    /// with an undercounted value. Set by the trivial `GROUP BY ... LIMIT` optimization for
    /// local single-stage aggregation (see `addAggregationStep` in the planner); requires
    /// `ANY` overflow mode without an overflow row.
    /// For the fixed hash map methods (8/16-bit keys) the cutoff stays inert and the
    /// aggregation is exact and complete — see `Aggregator::shared_kept_keys_cutoff_inert`.
    /// It is not serialized on purpose: a serialized plan has no `max_rows_to_group_by` instead.
    bool shared_kept_keys_for_overflow_any = false;

    /// Two-level aggregation settings (used for a large number of keys).
    /// With how many keys or the size of the aggregation state in bytes,
    /// two-level aggregation begins to be used. Enough to reach of at least one of the thresholds.
    /// 0 - the corresponding threshold is not specified.
    size_t group_by_two_level_threshold = 0;
    size_t group_by_two_level_threshold_bytes = 0;

    /// Settings to flush temporary data to the filesystem (external aggregation).
    /// 0 - do not use external aggregation.
    size_t max_bytes_before_external_group_by = 0;
    size_t min_bytes_before_external_group_by = 0;
    size_t min_free_disk_space = 0;

    /// Return empty result when aggregating without keys on empty set.
    bool empty_result_for_aggregation_by_empty_set = false;

    bool compile_aggregate_expressions = false;
    size_t min_count_to_compile_aggregate_expression = 0;

    bool enable_prefetch = false;
    bool optimize_group_by_constant_keys = false;
    float min_hit_rate_to_use_consecutive_keys_optimization = 0;
    StatsCollectingParams stats_collecting_params = {};

    bool enable_producing_buckets_out_of_order_in_aggregation = true;
    /// Merge the per-thread single-level hash tables in parallel, partitioned by the key hash,
    /// instead of the serial merge.
    bool enable_parallel_single_level_merge = false;
    /// Let the parallel single-level merge read the tables through their cell indexes when every table
    /// has one (see `Aggregator::mergesByCellIndex`), instead of scanning every cell of every table for
    /// each partition.
    bool enable_parallel_single_level_merge_by_index = true;

    bool enable_adaptive_aggregator = false;
    UInt64 adaptive_aggregator_freeze_threshold = 0;
    UInt64 adaptive_aggregator_freeze_threshold_bytes = 0;
    bool adaptive_aggregator_disable_thaw = false;
    /// Whether a frozen producer combines the misses of a key into one record when every aggregate
    /// depends on only some rows of its group (see `AdaptiveRowSelection`).
    bool adaptive_aggregator_combine_rows = false;

    bool use_aggregation_memory_tracker = true;

    /// Choices of the algorithm by the properties of the data of each block (see `AggregationKeyHints.h`).
    /// They do not change the result, so they are not serialized: the reader of a plan takes its own.
    /// Aggregate in a lookup table of packed keys while the ranges of the integer keys are narrow.
    bool use_key_range_hints = false;
    /// Add a run of rows with equal keys to its state at once if the block consists of long runs.
    bool use_key_run_hints = false;

    /// The resources of the server that executes the aggregation. They are not serialized: the reader of a plan takes its own.
    /// Zero threads mean the `max_threads` of that server.
    size_t max_threads = 0;
    TemporaryDataOnDiskScopePtr tmp_data_scope = nullptr;
};

}
