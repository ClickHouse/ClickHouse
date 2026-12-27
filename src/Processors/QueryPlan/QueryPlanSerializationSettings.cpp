#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>

/**
 * This file declares the concrete list of settings that are considered relevant for query plan step (de)serialization.
 * They are defined through the PLAN_SERIALIZATION_SETTINGS macro which is consumed by BaseSettings machinery
 * to generate traits, storage and accessor helpers.
 *
 * Macro structure:
 *  DECLARE(Type, name, default, description, flags)
 *  "flags" originate from BaseSettings (e.g. IMPORTANT) and may influence exposure or validation.
 */

namespace DB
{

// clang-format off

#define PLAN_SERIALIZATION_SETTINGS(DECLARE, ALIAS) \
    DECLARE(NonZeroUInt64, max_block_size, DEFAULT_BLOCK_SIZE, "Maximum block size in rows for reading", 0) \
    \
    DECLARE(UInt64, max_rows_in_distinct, 0, "Maximum number of elements during execution of DISTINCT.", 0) \
    DECLARE(UInt64, max_bytes_in_distinct, 0, "Maximum total size of state (in uncompressed bytes) in memory for the execution of DISTINCT.", 0) \
    DECLARE(OverflowMode, distinct_overflow_mode, OverflowMode::THROW, "What to do when the limit is exceeded.", 0) \
    DECLARE(UInt64, distinct_set_limit_for_enabling_bloom_filter, 1000000, "Maximum number of elements in pre DISTINCT that are stored as is in a set, when this threshold is exceeded if switches to bloom filter.", 0) \
    DECLARE(UInt64, distinct_bloom_filter_bytes, 512 * 1024, "Size in bytes of a bloom filter used as DISTINCT filter.", 0) \
    DECLARE(Double, distinct_pass_ratio_threshold_for_disabling_bloom_filter, 0.7, "If ratio of passed rows to checked rows is greater than this threshold the DISTINCT is considered as poorly performing and is disabled to reduce the overhead.", 0) \
    DECLARE(Double, distinct_bloom_filter_max_ratio_of_set_bits, 0.7, "If the number of set bits in a DISTINCT bloom filter exceeds this ratio the filter is completely disabled to reduce the overhead.", 0) \
    DECLARE(UInt64, max_bytes_before_external_distinct, 0, "Tracked query memory threshold that triggers external `DISTINCT`. See the corresponding query setting in `Settings`.", 0) \
    DECLARE(Double, max_bytes_ratio_before_external_distinct, 0., "Fraction of available memory used to derive the external `DISTINCT` trigger. See the corresponding query setting in `Settings`.", 0) \
    \
    DECLARE(UInt64, max_bytes_before_external_limit_by, 0, "Tracked query memory threshold that triggers external `LIMIT BY`. See the corresponding query setting in `Settings`.", 0) \
    DECLARE(Double, max_bytes_ratio_before_external_limit_by, 0., "Fraction of available memory used to derive the external `LIMIT BY` trigger. See the corresponding query setting in `Settings`.", 0) \
    \
    DECLARE(UInt64ZeroOrAtLeastTwo, max_external_merge_fan_in, 0, "Maximum simultaneous temporary-file inputs for external sorting, `DISTINCT` and `LIMIT BY` merges. Zero means unlimited, preserving the behavior of plans that omit this setting.", 0) \
    \
    DECLARE(UInt64, max_rows_to_sort, 0, "If more than the specified amount of records have to be processed for ORDER BY operation, the behavior will be determined by the 'sort_overflow_mode' which by default is - throw an exception", 0) \
    DECLARE(UInt64, max_bytes_to_sort, 0, "If more than the specified amount of (uncompressed) bytes have to be processed for ORDER BY operation, the behavior will be determined by the 'sort_overflow_mode' which by default is - throw an exception", 0) \
    DECLARE(OverflowMode, sort_overflow_mode, OverflowMode::THROW, "What to do when the limit is exceeded.", 0) \
    \
    DECLARE(UInt64, prefer_external_sort_block_bytes, DEFAULT_BLOCK_SIZE * 256, "Preferred block size in bytes for spill files used by external `ORDER BY` and `DISTINCT`.", 0) \
    DECLARE(UInt64, max_bytes_before_external_sort, 0, "If memory usage during ORDER BY operation is exceeding this threshold in bytes, activate the 'external sorting' mode (spill data to disk). Recommended value is half of available system memory.", 0) \
    DECLARE(Double, max_bytes_ratio_before_external_sort, 0.5, "The ratio of available memory that is allowed for `ORDER BY`. Once reached, external sort is used.", 0) \
    DECLARE(Bool, read_in_order_use_buffering, true, "Buffer the streams of a read in order in front of their merge, so each of them reads ahead while the merge takes rows from the others. See the corresponding query setting in `Settings`.", 0) \
    DECLARE(Bool, read_in_order_use_virtual_row_per_block, false, "Whether a read in order sends a virtual row after every block. It turns off the buffering of `read_in_order_use_buffering`. See the corresponding query setting in `Settings`.", 0) \
    DECLARE(UInt64, min_bytes_before_external_sort, 0, "The minimum size in bytes of the data of one sorting stream before external `ORDER BY` writes it to disk.", 0) \
    DECLARE(UInt64, max_bytes_before_remerge_sort, 1000000000, "In case of `ORDER BY` with `LIMIT`, when the memory used by the blocks accumulated since the previous such step is higher than specified threshold, perform additional steps of merging blocks before final merge to keep just top `LIMIT` rows. Before spilling to disk because of `max_bytes_before_external_sort`, all accumulated blocks are counted.", 0) \
    DECLARE(Float, remerge_sort_lowered_memory_bytes_ratio, 2., "If memory usage after remerge does not reduced by this ratio, remerge will be disabled.", 0) \
    DECLARE(UInt64, min_free_disk_space_for_temporary_data, 0, "The minimum free disk space, in bytes, to keep while writing temporary data for external sorting, `full_sorting_merge` joins, aggregation, `DISTINCT` and `LIMIT BY`.", 0) \
    \
    DECLARE(UInt64, aggregation_in_order_max_block_bytes, 50000000, "Maximal size of block in bytes accumulated during aggregation in order of primary key. Lower block size allows to parallelize more final merge stage of aggregation.", 0) \
    DECLARE(Bool, aggregation_in_order_memory_bound_merging, true, "Enable memory bound merging strategy when in-order is applied.", 0) \
    DECLARE(Bool, aggregation_sort_result_by_bucket_number, true, "Send intermediate aggregation result in order of bucket number.", 0) \
    \
    DECLARE(UInt64, max_rows_to_group_by, 0, "If aggregation during GROUP BY is generating more than the specified number of rows (unique GROUP BY keys), the behavior will be determined by the 'group_by_overflow_mode' which by default is - throw an exception, but can be also switched to an approximate GROUP BY mode.", 0) \
    DECLARE(OverflowModeGroupBy, group_by_overflow_mode, OverflowMode::THROW, "What to do when the limit is exceeded.", 0) \
    DECLARE(UInt64, group_by_two_level_threshold, 100000, "From what number of keys, a two-level aggregation starts. 0 - the threshold is not set.", 0) \
    DECLARE(UInt64, group_by_two_level_threshold_bytes, 50000000, "From what size of the aggregation state in bytes, a two-level aggregation begins to be used. 0 - the threshold is not set. Two-level aggregation is used when at least one of the thresholds is triggered.", 0) \
    DECLARE(UInt64, max_bytes_before_external_group_by, 0, "If memory usage during GROUP BY operation is exceeding this threshold in bytes, activate the 'external aggregation' mode (spill data to disk). Recommended value is half of available system memory.", 0) \
    DECLARE(UInt64, min_bytes_before_external_group_by, 0, "The minimum size in bytes of the aggregation state of one thread before external GROUP BY writes it to disk.", 0) \
    DECLARE(Bool, empty_result_for_aggregation_by_empty_set, false, "Return empty result when aggregating without keys on empty set.", 0) \
    DECLARE(Bool, compile_aggregate_expressions, true, "Compile aggregate functions to native code.", 0) \
    DECLARE(UInt64, min_count_to_compile_aggregate_expression, 3, "The number of identical aggregate expressions before they are JIT-compiled", 0) \
    DECLARE(Bool, enable_software_prefetch_in_aggregation, true, "Enable use of software prefetch in aggregation", 0) \
    DECLARE(Bool, optimize_group_by_constant_keys, true, "Optimize GROUP BY when all keys in block are constant", 0) \
    DECLARE(Float, min_hit_rate_to_use_consecutive_keys_optimization, 0.5, "Minimal hit rate of a cache which is used for consecutive keys optimization in aggregation to keep it enabled", 0) \
    DECLARE(Bool, collect_hash_table_stats_during_aggregation, true, "Enable collecting hash table statistics to optimize memory allocation", 0) \
    DECLARE(UInt64, max_entries_for_hash_table_stats, 10'000, "How many entries hash table statistics collected during aggregation is allowed to have", 0) \
    DECLARE(UInt64, max_size_to_preallocate_for_aggregation, 100'000'000, "For how many elements it is allowed to preallocate space in all hash tables in total before aggregation", 0) \
    DECLARE(Bool, enable_producing_buckets_out_of_order_in_aggregation, true, "Allow aggregation to produce buckets out of order.", 0) \
    DECLARE(Bool, enable_parallel_single_level_merge, false, "Parallelize the final merge of the single-level aggregation hash tables by splitting the key space into disjoint hash partitions that the threads merge independently.", 0) \
    DECLARE(Bool, enable_parallel_single_level_merge_by_index, true, "Let the parallel merge of single-level aggregation hash tables read the tables of the adaptive aggregator through the indexes of their cells.", 0) \
    DECLARE(Bool, enable_packed_string_keys_in_aggregation, true, "Use the PackedStringRef-based hash table for single-String-key aggregation.", 0) \
    DECLARE(Bool, enable_fixed_and_packed_string_keys_in_aggregation, false, "Use the dedicated hash table for aggregation by fixed-width keys and one String key. Off by default, the method of an initiator that predates the setting. From `DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_HASH_VERSION`, `Aggregating` and `MergingAggregated` carry the choice in their bytes and do not use this setting.", 0) \
    DECLARE(Bool, enable_nullable_fixed_and_packed_string_keys_in_aggregation, false, "Let the dedicated hash table for aggregation by fixed-width keys and one String key take nullable keys, with a byte of null flags. This server does not write it: `Aggregating` and `MergingAggregated` carry the aggregation hash version in their bytes. It reads it only from a plan without the hash version.", 0) \
    DECLARE(Bool, enable_adaptive_aggregator, false, "Enable the adaptive GROUP BY algorithm: each thread's local hash table freezes once it reaches adaptive_aggregator_freeze_threshold keys or its hash-table buffer reaches adaptive_aggregator_freeze_threshold_bytes, and new keys are aggregated exactly once, inside the bucket-parallel merge.", 0) \
    DECLARE(UInt64, adaptive_aggregator_freeze_threshold, 0, "The number of keys at which the adaptive aggregator freezes a thread's local hash table.", 0) \
    DECLARE(UInt64, adaptive_aggregator_freeze_threshold_bytes, 0, "The size of its hash-table buffer at which the adaptive aggregator freezes a thread's local hash table, whichever of this and the key-count threshold is reached first; 0 disables the byte bound.", 0) \
    DECLARE(Bool, adaptive_aggregator_disable_thaw, false, "Keep the adaptive aggregator's local tables frozen whatever the repeats of the staged keys, ignoring a thaw verdict remembered in the hash-table statistics.", 0) \
    ALIAS(Bool, adaptive_aggregator_combine_rows, false, "Combine rows of the same key in the adaptive aggregator when no aggregate function needs them on their own, as with argMax, any, count, or uniq of repeated values. Release 26.12 names it `adaptive_aggregator_combine_arg_min_max`.", 0, adaptive_aggregator_combine_arg_min_max) \
    DECLARE(Bool, distributed_aggregation_memory_efficient, true, "Is the memory-saving mode of distributed aggregation enabled", 0) \
    \
    DECLARE(TotalsMode, totals_mode, TotalsMode::AFTER_HAVING_EXCLUSIVE, "How to calculate TOTALS when HAVING is present, as well as when max_rows_to_group_by and group_by_overflow_mode = 'any' are present.", IMPORTANT) \
    DECLARE(Float, totals_auto_threshold, 0.5, "The threshold for totals_mode = 'auto'.", 0) \
    \
    DECLARE(QueryPlanJoinAlgorithm, join_algorithm, "direct,parallel_hash,hash", "Specifies which JOIN algorithm is used.", 0) \
    DECLARE(Bool, allow_block_nested_loop_join, true, "Allow the block nested loop join to execute a JOIN whose ON section determines no join key, instead of rejecting it.", 0) \
    \
    DECLARE(UInt64, max_rows_in_join, 0, "Maximum size of the hash table for JOIN (in number of rows).", 0) \
    DECLARE(UInt64, max_bytes_in_join, 0, "Maximum size of the hash table for JOIN (in number of bytes in memory).", 0) \
    DECLARE(UInt64, default_max_bytes_in_join, 1000000000, "Maximum size of right-side table if limit is required but max_bytes_in_join is not set.", 0) \
    DECLARE(UInt64, max_joined_block_size_rows, DEFAULT_BLOCK_SIZE, "Maximum block size for JOIN result (if join algorithm supports it). 0 means unlimited.", 0) \
    DECLARE(UInt64, max_joined_block_size_bytes, 4 * 1024 * 1024, "Maximum block size in bytes for JOIN result (if join algorithm supports it). 0 means unlimited.", 0) \
    DECLARE(UInt64, min_joined_block_size_rows, DEFAULT_BLOCK_SIZE, "Minimum block size in rows for JOIN input and output blocks (if join algorithm supports it). Small blocks will be squashed. 0 means unlimited.", 0) \
    DECLARE(UInt64, min_joined_block_size_bytes, 524288, "Minimum block size in bytes for JOIN input and output blocks (if join algorithm supports it). Small blocks will be squashed. 0 means unlimited.)", 0) \
    DECLARE(Bool, joined_block_split_single_row, false, "Allow to chunk hash join result by rows corresponding to single row from left table.", 0) \
    DECLARE(Bool, parallel_non_joined_rows_processing, true, "Allow parallel processing of non-joined rows from the right table in RIGHT and FULL JOINs.", 0) \
    \
    DECLARE(Bool, use_join_disjunctions_push_down, false, "Enable JOIN disjunction pushdown: allows pushing safe OR-branch predicates from JOIN conditions down to the respective left/right inputs so storages can pre-filter. Applied only when each top-level OR branch contributes a deterministic predicate for the target side.", 0) \
    \
    DECLARE(OverflowMode, join_overflow_mode, OverflowMode::THROW, "What to do when the limit is exceeded.", 0) \
    DECLARE(Bool, join_any_take_last_row, false, "Changes the behaviour of join operations with `ANY` strictness.", 0) \
    \
    DECLARE(UInt64, cross_join_min_rows_to_compress, 10000000, "Minimal count of rows to compress block in CROSS JOIN. Zero value means - disable this threshold. This block is compressed when any of the two thresholds (by rows or by bytes) are reached.", 0) \
    DECLARE(UInt64, cross_join_min_bytes_to_compress, 1_GiB, "Minimal size of block to compress in CROSS JOIN. Zero value means - disable this threshold. This block is compressed when any of the two thresholds (by rows or by bytes) are reached.", 0) \
    \
    DECLARE(UInt64, partial_merge_join_left_table_buffer_bytes, 0, "If not 0 group left table blocks in bigger ones for left-side table in partial merge join. It uses up to 2x of specified memory per joining thread.", 0) \
    DECLARE(UInt64, partial_merge_join_rows_in_right_blocks, 65536, "Limits sizes of right-hand join data blocks in partial merge join algorithm for [JOIN](/reference/statements/select/join) queries.", 0) \
    DECLARE(UInt64, join_on_disk_max_files_to_merge, 64, "Limits the number of files allowed for parallel sorting in MergeJoin operations when they are executed on disk.", 0) \
    \
    DECLARE(NonZeroUInt64, grace_hash_join_initial_buckets, 1, "Initial number of grace hash join buckets", 0) \
    DECLARE(NonZeroUInt64, grace_hash_join_max_buckets, 1024, "Limit on the number of grace hash join buckets", 0) \
    \
    DECLARE(UInt64, max_bytes_before_external_join, 0, "If set to a non-zero value and `join_algorithm` is `hash`, `parallel_hash`, `default`, or `auto`, the hash join will automatically be converted to grace hash join to enable spilling to disk when the right-side data exceeds this many bytes. When set to 0 (default), automatic spilling is disabled.", 0) \
    DECLARE(Double, max_bytes_ratio_before_external_join, 0., "Spill threshold for hash joins expressed as a fraction of available memory. Combined with the absolute `max_bytes_before_external_join`, the smaller resulting threshold applies. The ratio is recomputed on each executor against its local memory limits.", 0) \
    \
    DECLARE(UInt64, max_rows_in_set_to_optimize_join, 0, "Maximal size of the set to filter joined tables by each other's row sets before joining.", 0) \
    DECLARE(String, temporary_files_codec, "LZ4", "Sets compression codec for temporary files used in sorting and joining operations on disk.", 0) \
    DECLARE(NonZeroUInt64, temporary_files_buffer_size, DBMS_DEFAULT_BUFFER_SIZE, "Size of the buffer for temporary files writers. Larger buffer size means less system calls, but more memory consumption.", 0) \
    \
    DECLARE(Bool, collect_hash_table_stats_during_joins, true, "Enable collecting hash table statistics to optimize memory allocation", 0) \
    DECLARE(UInt64, max_size_to_preallocate_for_joins, 1'000'000'000'000, "For how many elements it is allowed to preallocate space in all hash tables in total before join", 0) \
    DECLARE(UInt64, parallel_hash_join_threshold, 100'000, "For an `INNER`, `LEFT`, `RIGHT` or `FULL` hash join, this threshold decides how the hash table is built: below it with a right-table estimate, as one part on one thread; at or above it, and also without an estimate, in parts that up to `max_threads` threads fill at the same time.", 0) \
    DECLARE(HashJoinLayout, hash_join_layout, HashJoinLayout::AUTO, "How an `INNER`, `LEFT`, `RIGHT` or `FULL` hash join builds its hash table: `auto` (by `parallel_hash_join_threshold`), `serial` (one part on one thread) or `parallel` (parts that up to `max_threads` threads fill at the same time).", 0) \
    DECLARE(UInt64, join_output_by_rowlist_perkey_rows_threshold, 5, "The lower limit of per-key average rows in the right table to determine whether to output by row list in hash join.", 0) \
    DECLARE(Bool, allow_experimental_join_right_table_sorting, false, "If it is set to true, and the conditions of `join_to_sort_minimum_perkey_rows` and `join_to_sort_maximum_table_rows` are met, rerange the right table by key to improve the performance in left or inner hash join.", 0) \
    DECLARE(Bool, allow_dynamic_type_in_join_keys, false, "Allows using Dynamic type in JOIN keys", 0) \
    DECLARE(UInt64, join_to_sort_minimum_perkey_rows, 40, "The lower limit of per-key average rows in the right table to determine whether to rerange the right table by key in left or inner join. This setting ensures that the optimization is not applied for sparse table keys", 0) \
    DECLARE(UInt64, join_to_sort_maximum_table_rows, 10000, "The maximum number of rows in the right table to determine whether to rerange the right table by key in left or inner join.", 0) \
    \
    DECLARE(UInt64, join_runtime_filter_exact_values_limit, 10000, "Maximum number of elements in runtime filter that are stored as is in a set, when this threshold is exceeded if switches to bloom filter.", 0) \
    DECLARE(UInt64, join_runtime_filter_exact_bytes_limit, 0, "Max bytes of the exact key set before switching to bloom; 0 means the bloom filter size. Transported filters may raise this above the bloom size from plan-time row estimates.", 0) \
    DECLARE(UInt64, join_runtime_bloom_filter_bytes, 512 * 1024, "Size in bytes of a bloom filter used as JOIN runtime filter.", 0) \
    DECLARE(UInt64, join_runtime_bloom_filter_hash_functions, 3, "Number of hash functions in a bloom filter used as JOIN runtime filter.", 0) \
    DECLARE(Double, join_runtime_filter_pass_ratio_threshold_for_disabling, 0.7, "If ratio of passed rows to checked rows is greater than this threshold the runtime filter is considered as poorly performing and is disabled for the next `join_runtime_filter_blocks_to_skip_before_reenabling` blocks to reduce the overhead.", 0) \
    DECLARE(UInt64, join_runtime_filter_blocks_to_skip_before_reenabling, 30, "Number of blocks that are skipped before trying to dynamically re-enable a runtime filter that previously was disabled due to poor filtering ratio.", 0) \
    DECLARE(Double, join_runtime_bloom_filter_max_ratio_of_set_bits, 0.7, "If the number of set bits in a runtime bloom filter exceeds this ratio the filter is completely disabled to reduce the overhead.", 0) \
    \
    DECLARE(UInt64, window_sliding_aggregation_min_frame_rows, 0, "The smallest window frame, in rows, for which an aggregate function over a frame with a moving start is calculated from merged partial aggregation states. 0 turns it off, which is also what a plan from a peer that does not know the setting means.", 0) \
    \
    DECLARE(Bool, enable_lazy_columns_replication, false, "When enabled, replication of columns data during ARRAY JOIN and JOIN is performed lazily", 0) \
    DECLARE(HashJoinAmacMode, enable_amac_in_hash_join, HashJoinAmacMode::AUTO, "Asynchronous memory access chaining (AMAC) for hash join lookups: `auto`, `on` or `off`. See the corresponding query setting in `Settings`.", 0) \
    DECLARE(Bool, enable_software_prefetch_in_join, true, "Enable use of software prefetch in hash join probe phase", 0) \
    DECLARE(Bool, legacy_join_size_limits_trigger_spilling, false, "Treat max_rows_in_join / max_bytes_in_join as a spill trigger instead of a hard cap", 0) \
    DECLARE(Bool, serialize_string_in_memory_with_zero_byte, true, "Whether the initiator serializes the String values inside the keys of aggregation with a zero byte at the end. This server always serializes them without the byte and always writes `false`. On by default, which is the layout of an initiator that has the `serialize_string_in_memory_with_zero_byte` setting and does not write the name.", 0) \
    DECLARE(Bool, use_aggregation_memory_tracker, true, "Measure the size of the aggregation state compared with `group_by_two_level_threshold_bytes` with the memory tracker dedicated to the aggregation. When disabled, the size is measured as the growth of the memory usage of the whole query since the aggregation was created.", 0) \
    DECLARE(Bool, use_hash_table_stats_for_join_reordering, false, "Enable using collected hash table statistics for cardinality estimation during join reordering", 0) \
    DECLARE(Bool, enable_join_fixed_hash_table_conversion, true, R"(Enable converting the hash table to a flat array for joins when the key is a single integer with a small value range)", 0) \
    DECLARE(Bool, enable_join_key_only_hash_tables, true, R"(Use hash tables that store the join keys alone, without a reference to a right row, for joins whose result can never contain a value taken from a right row: `LEFT ANTI`, and `LEFT SEMI` when no right column is selected. Such a table has a smaller cell and lets the right blocks be dropped instead of stored.)", 0) \
    DECLARE(Bool, enable_robin_hood_hash_for_joins, false, R"(Allow the hash tables of a hash join that splits its hash table into parts to switch to the Robin Hood mode when they become large.)", 0) \
    DECLARE(Bool, enable_robin_hood_hash_under_memory_pressure, false, R"(Let the hash tables of a hash join that splits its hash table into parts switch to the Robin Hood mode, or be halved in that mode, when the join would otherwise spill or exceed the memory limit. Off by default, so a plan without the name never switches or halves them under memory pressure.)", 0) \
    DECLARE(Bool, join_runtime_filter_from_fixed_hash_table, true, R"(When the hash join build side was converted to a FixedHashMap (see `enable_join_fixed_hash_table_conversion`), use that hash map directly as the runtime filter.)", 0) \
    DECLARE(Bool, enable_packed_string_keys_in_hash_join, false, "Store the single `String` key of a hash join in 16 bytes: inline up to 15 bytes, as a 127-bit `SipHash` for longer keys. Off by default, so a plan without the name compares the keys exactly.", 0) \
    DECLARE(UInt64, min_rows_for_packed_string_keys_in_hash_join, 0, "The minimum estimated number of rows in the right side of a join that would hash every left key, for `enable_packed_string_keys_in_hash_join` to apply. 0 packs the keys of every join.", 0) \
    DECLARE(Bool, enable_hash_join_row_store, true, "Enable transforming the payload of a hash join into a row-major layout.", 0) \
    DECLARE(Double, min_rows_ratio_for_hash_join_row_store, 3.0, "Minimum estimated ratio of join output rows to build-side rows to enable transforming hash join payload to row-major. 0 means the transformation is always allowed.", 0) \
    DECLARE(UInt64, min_string_column_bytes_for_hash_join_row_store, 8_MiB, "Minimum estimated size of a build-side `String` column, the estimated number of rows multiplied by the average value size from statistics, to store it in the hash join row store. 0 means `String` columns are not stored in the row store.", 0) \


// clang-format on

DECLARE_SETTINGS_TRAITS(QueryPlanSerializationSettingsTraits, PLAN_SERIALIZATION_SETTINGS, QUERY_PLAN_SERIALIZATION_SETTINGS_SUPPORTED_TYPES)
IMPLEMENT_SETTINGS_TRAITS(QueryPlanSerializationSettingsTraits, PLAN_SERIALIZATION_SETTINGS, QueryPlanSerializationSettings, QueryPlanSerializationSetting)


QueryPlanSerializationSettings::QueryPlanSerializationSettings() : impl(std::make_unique<QueryPlanSerializationSettingsImpl>())
{
}

QueryPlanSerializationSettings::QueryPlanSerializationSettings(const QueryPlanSerializationSettings & settings) : impl(std::make_unique<QueryPlanSerializationSettingsImpl>(*settings.impl))
{
}

QueryPlanSerializationSettings::~QueryPlanSerializationSettings() = default;

void QueryPlanSerializationSettings::write(WriteBuffer & out) const
{
    impl->write(out);
}

void QueryPlanSerializationSettings::read(ReadBuffer & in)
{
    impl->read(in);
}

QUERY_PLAN_SERIALIZATION_SETTINGS_SUPPORTED_TYPES(QueryPlanSerializationSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)

}
