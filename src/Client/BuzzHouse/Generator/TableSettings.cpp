#include <Client/BuzzHouse/Generator/RandomSettings.h>

namespace DB
{
namespace ErrorCodes
{
extern const int BUZZHOUSE;
}
}

namespace BuzzHouse
{


static const auto bytesRangeSetting
    = CHSetting(bytesRange, {"0", "1", "2", "4", "8", "32", "1024", "2048", "4096", "16384", "'10M'"}, false);

static const auto bytesRangeNonZeroSetting
    = CHSetting(bytesRangeNonZero, {"1", "2", "4", "8", "32", "1024", "2048", "4096", "16384", "'10M'"}, false);

static const auto highRangeSetting
    = CHSetting(highRange, {"0", "1", "2", "4", "8", "32", "64", "1024", "2048", "4096", "16384", "'10M'"}, false);

static const auto highRangeNonZeroSetting
    = CHSetting(highRangeNonZero, {"1", "2", "4", "8", "32", "64", "1024", "2048", "4096", "16384"}, false);

/// For test-only sleeps: `sleep_before_loading_outdated_parts_ms` can't be interrupted, so hours-long values outlast a shutdown.
static const auto shortSleepMsSetting = CHSetting(
    [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 5000)); },
    {"0", "1", "100", "1000", "5000"},
    false);

static const auto indexGranularityBytesSetting = CHSetting(
    [](RandomGenerator & rg, FuzzConfig &)
    {
        static const std::vector<uint64_t> choices = {1024, 2048, 4096, 8192, 16384, 32768, 1048576};
        return std::to_string(rg.pickRandomly(choices));
    },
    {"1024", "2048", "4096", "8192", "16384", "1048576"},
    false);

static const auto rowsRangeSetting
    = CHSetting(rowsRange, {"0", "1", "2", "4", "8", "32", "64", "1024", "2048", "4096", "16384", "'10M'"}, false);

static const auto bucketsRangeSetting = CHSetting(
    [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 16)); },
    {"0", "1", "2", "4", "8", "16"},
    false);

static const auto bucketsRangeNonZeroSetting = CHSetting(
    [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 16)); },
    {"1", "2", "4", "8", "16"},
    false);

static std::unordered_map<String, CHSetting> mergeTreeTableSettings = {
    {"adaptive_codec_selection_period", bucketsRangeNonZeroSetting},
    {"adaptive_write_buffer_initial_size", bytesRangeNonZeroSetting},
    {"add_implicit_is_deleted_column_constraint_for_replacing_engine", trueOrFalseSetting},
    {"add_implicit_sign_column_constraint_for_collapsing_engine", trueOrFalseSetting},
    {"add_minmax_index_for_block_number_column", trueOrFalseSetting},
    {"add_minmax_index_for_block_offset_column", trueOrFalseSetting},
    {"add_minmax_index_for_numeric_columns", trueOrFalseSetting},
    {"add_minmax_index_for_string_columns", trueOrFalseSetting},
    {"add_minmax_index_for_temporal_columns", trueOrFalseSetting},
    {"allow_coalescing_columns_in_partition_or_order_key", trueOrFalseSetting},
    {"allow_commit_order_projection", trueOrFalseSetting},
    {"allow_dimensions_outside_sorting_key", trueOrFalseSetting},
    {"allow_experimental_replacing_merge_with_cleanup", trueOrFalseSetting},
    {"allow_floating_point_partition_key", trueOrFalseSetting},
    {"allow_minmax_index_for_json", trueOrFalseSetting},
    {"allow_nullable_key", trueOrFalseSetting},
    {"allow_part_offset_column_in_projections", trueOrFalseSetting},
    {"allow_reduce_blocking_parts_task", trueOrFalseSetting},
    {"allow_remote_fs_zero_copy_replication", trueOrFalseSetting},
    {"allow_summing_columns_in_partition_or_order_key", trueOrFalseSetting},
    {"allow_suspicious_indices", trueOrFalseSetting},
    {"allow_tuple_element_aggregation", trueOrFalseSetting},
    {"allow_vector_similarity_index_in_specialized_merge_tree", trueOrFalseSettingNoOracle},
    {"allow_vertical_merges_from_compact_to_wide_parts", trueOrFalseSetting},
    {"alter_column_secondary_index_mode",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'throw'", "'drop'", "'rebuild'", "'compatibility'"};
             return rg.pickRandomly(choices);
         },
         {"'throw'", "'drop'", "'rebuild'", "'compatibility'"},
         false)},
    {"always_fetch_merged_part", trueOrFalseSetting},
    {"always_fetch_mutated_part", trueOrFalseSetting},
    {"always_use_copy_instead_of_hardlinks", trueOrFalseSetting},
    {"apply_patches_on_merge", trueOrFalseSetting},
    {"assign_part_uuids", trueOrFalseSetting},
    {"async_block_ids_cache_update_wait_ms", highRangeSetting},
    {"async_insert", trueOrFalseSetting},
    {"auto_statistics_types",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return settingCombinations(rg, {"tdigest", "countmin", "uniq", "basic"}); },
         {"'tdigest'", "'countmin'", "'uniq'", "'basic'"},
         false)},
    {"background_task_preferred_step_execution_time_ms", highRangeSetting},
    {"cache_populated_by_fetch", trueOrFalseSetting},
    {"cache_temporarily_for_merges", trueOrFalseSetting},
    {"check_part_use_direct_io", trueOrFalseSetting},
    {"check_sample_column_is_correct", trueOrFalseSetting},
    {"cleanup_delay_period", highRangeSetting},
    {"cleanup_delay_period_random_add", highRangeSetting},
    {"cleanup_thread_preferred_points_per_iteration", rowsRangeSetting},
    {"cleanup_threads", threadSetting},
    {"clone_replica_zookeeper_create_get_part_batch_size", highRangeNonZeroSetting},
    {"columns_and_secondary_indices_sizes_lazy_calculation", trueOrFalseSetting},
    {"compact_parts_max_bytes_to_buffer", bytesRangeSetting},
    {"compact_parts_max_granules_to_buffer", highRangeNonZeroSetting},
    {"compact_parts_merge_max_bytes_to_prefetch_part", bytesRangeSetting},
    {"compatibility_allow_sampling_expression_not_in_primary_key", trueOrFalseSetting},
    {"compress_marks", trueOrFalseSetting},
    {"compress_per_column_in_compact_parts", trueOrFalseSetting},
    {"compress_per_substream_in_compact_parts", trueOrFalseSetting},
    {"compress_primary_key", trueOrFalseSetting},
    {"compute_exact_num_defaults_for_sparse_columns", trueOrFalseSetting},
    {"concurrent_part_removal_threshold",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 100)); }, {}, false)},
    {"concurrent_part_removal_threshold_for_remote_disk",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 100)); }, {}, false)},
    {"count_affected_rows_in_mutations", trueOrFalseSetting},
    {"dead_blobs_to_delay_insert", highRangeSetting},
    {"dead_blobs_to_throw_insert", highRangeSetting},
    {"deduplicate_merge_projection_mode",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'ignore'", "'throw'", "'drop'", "'rebuild'"};
             return rg.pickRandomly(choices);
         },
         {"'ignore'", "'throw'", "'drop'", "'rebuild'"},
         false)},
    {"deduplication_hashes_cache_update_wait_ms", highRangeSetting},
    {"delay_merges_after_startup_seconds",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 10)); }, {}, false)},
    {"delay_outdated_parts_loading_after_startup_seconds",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 10)); }, {}, false)},
    {"detach_not_byte_identical_parts", trueOrFalseSetting},
    {"detach_old_local_parts_when_cloning_replica", trueOrFalseSetting},
    {"disable_detach_partition_for_zero_copy_replication", trueOrFalseSetting},
    {"disable_fetch_partition_for_zero_copy_replication", trueOrFalseSetting},
    {"disable_freeze_partition_for_zero_copy_replication", trueOrFalseSetting},
    {"distributed_index_analysis_min_indexes_bytes_to_activate", bytesRangeSetting},
    {"distributed_index_analysis_min_parts_to_activate",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 128)); },
         {"0", "1"},
         false)},
    {"dynamic_serialization_version",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'v1'", "'v2'", "'v3'"};
             return rg.pickRandomly(choices);
         },
         {"'v1'", "'v2'", "'v3'"},
         false)},
    /// Picks a codec per block on merge, so the data read back must stay the same
    {"empty_parts_lifetime", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 60)); }, {}, false)},
    {"enable_adaptive_codec_selection", trueOrFalseSetting},
    {"enable_block_number_column", trueOrFalseSetting},
    {"enable_block_offset_column", trueOrFalseSetting},
    {"enable_index_granularity_compression", trueOrFalseSetting},
    {"enable_max_bytes_limit_for_min_age_to_force_merge", trueOrFalseSetting},
    {"enable_merge_checkpoints", trueOrFalseSetting},
    {"enable_mixed_granularity_parts", trueOrFalseSetting},
    {"enable_replacing_merge_with_cleanup_for_min_age_to_force_merge", trueOrFalseSetting},
    {"enable_row_mask_update_coalescing", trueOrFalseSetting},
    {"enable_text_index_phrase_search", trueOrFalseSetting},
    {"enable_the_endpoint_id_with_zookeeper_name_prefix", trueOrFalseSetting},
    {"enable_vertical_merge_algorithm", trueOrFalseSetting},
    {"enforce_index_structure_match_on_partition_manipulation", trueOrFalseSetting},
    {"escape_variant_subcolumn_filenames", trueOrFalseSetting},
    {"exclude_deleted_rows_for_part_size_in_merge", trueOrFalseSetting},
    {"exclude_materialize_skip_indexes_on_merge",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             String res;
             std::vector<uint32_t> choices = {0, 1, 2, 3, 4};
             const uint32_t nchoices = rg.randomInt<uint32_t>(0, static_cast<uint32_t>(choices.size()));

             std::shuffle(choices.begin(), choices.end(), rg.generator);
             for (uint32_t i = 0; i < nchoices; i++)
             {
                 if (i != 0)
                 {
                     res += ",";
                 }
                 res += "i";
                 res += std::to_string(choices[i]);
             }
             return "'" + res + "'";
         },
         {},
         false)},
    {"exclude_materialize_statistics_on_merge",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return settingCombinations(rg, {"c0", "c1", "c2", "c3", "c4"}); }, {}, false)},
    {"execute_merges_on_single_replica_time_threshold", highRangeSetting},
    {"finished_mutations_to_keep", rowsRangeSetting},
    {"force_read_through_cache_for_merges", trueOrFalseSetting},
    {"fsync_after_insert", trueOrFalseSetting},
    {"fsync_part_directory", trueOrFalseSetting},
    {"group_fsync_before_insert_finish", CHSetting([](RandomGenerator & rg, FuzzConfig &) { static const DB::Strings choices = {"'auto'", "0", "1"}; return rg.pickRandomly(choices); }, {}, false)},
    {"inactive_parts_to_delay_insert", highRangeSetting},
    {"inactive_parts_to_throw_insert", highRangeSetting},
    {"index_granularity", highRangeNonZeroSetting},
    {"index_granularity_bytes", indexGranularityBytesSetting},
    {"initialization_retry_period", highRangeSetting},
    {"lightweight_mutation_projection_mode",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'throw'", "'drop'", "'rebuild'"};
             return rg.pickRandomly(choices);
         },
         {"'throw'", "'drop'", "'rebuild'"},
         false)},
    {"load_existing_rows_count_for_old_parts", trueOrFalseSetting},
    {"lock_acquire_timeout_for_background_operations", highRangeSetting},
    {"map_buckets_coefficient", probRangeSetting},
    {"map_buckets_min_avg_size", rowsRangeSetting},
    {"map_buckets_strategy",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'constant'", "'sqrt'", "'linear'"};
             return rg.pickRandomly(choices);
         },
         {"'constant'", "'sqrt'", "'linear'"},
         false)},
    {"map_serialization_version",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'basic'", "'with_buckets'"};
             return rg.pickRandomly(choices);
         },
         {"'basic'", "'with_buckets'"},
         false)},
    {"map_serialization_version_for_zero_level_parts",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'basic'", "'with_buckets'"};
             return rg.pickRandomly(choices);
         },
         {"'basic'", "'with_buckets'"},
         false)},
    {"marks_compress_block_size", highRangeNonZeroSetting},
    {"materialize_projections_on_insert", trueOrFalseSetting},
    {"materialize_projections_on_merge", trueOrFalseSetting},
    {"materialize_skip_indexes_on_merge", trueOrFalseSetting},
    {"materialize_statistics_on_merge", trueOrFalseSetting},
    {"materialize_ttl_recalculate_only", trueOrFalseSetting},
    {"max_avg_part_size_for_too_many_parts", bytesRangeSetting},
    {"max_buckets_in_map",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 64)); },
         {"1", "2", "4", "8", "16", "32"},
         false)},
    {"max_bytes_to_buffer_for_packed_part",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "1", "1048576"};
             return rg.pickRandomly(choices);
         },
         {"0", "1", "1048576"},
         false)},
    {"max_bytes_to_merge_at_max_space_in_pool", bytesRangeSetting},
    {"max_bytes_to_merge_at_min_space_in_pool", bytesRangeSetting},
    {"max_cleanup_delay_period", highRangeSetting},
    {"max_compress_block_size", highRangeSetting},
    {"max_concurrent_queries", highRangeSetting},
    {"max_delay_to_insert", highRangeSetting},
    {"max_delay_to_mutate_ms", highRangeSetting},
    {"max_digestion_size_per_segment", bytesRangeSetting},
    {"max_file_name_length",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 128)); }, {}, false)},
    {"max_files_to_modify_in_alter_columns",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 100)); }, {}, false)},
    {"max_files_to_remove_in_alter_columns",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 100)); }, {}, false)},
    {"max_memory_ratio_to_activate_adaptive_write_buffer",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "0.03125", "1"};
             return rg.pickRandomly(choices);
         },
         {"0", "0.03125", "1"},
         false)},
    {"max_merge_delayed_streams_for_parallel_write", threadSetting},
    {"max_merge_selecting_sleep_ms", highRangeSetting},
    {"max_number_of_merges_with_ttl_in_pool", threadSetting},
    {"max_number_of_mutations_for_replica",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 100)); }, {}, false)},
    {"max_part_loading_threads", threadSetting},
    {"max_part_removal_threads", threadSetting},
    {"max_partitions_to_read",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         { return std::to_string(rg.nextBool() ? -1 : static_cast<int64_t>(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 100))); },
         {"-1", "1", "2", "10"},
         false)},
    {"max_parts_in_total", highRangeSetting},
    {"max_parts_to_merge_at_once",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 1000)); },
         {"0", "1", "2", "8", "10", "100"},
         false)},
    {"max_postpone_time_for_failed_mutations_ms", highRangeSetting},
    {"max_postpone_time_for_failed_replicated_fetches_ms", highRangeSetting},
    {"max_postpone_time_for_failed_replicated_merges_ms", highRangeSetting},
    {"max_postpone_time_for_failed_replicated_tasks_ms", highRangeSetting},
    {"max_projections",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 0, 25)); },
         {"0", "1", "5", "25"},
         false)},
    {"max_replicated_fetches_network_bandwidth", bytesRangeSetting},
    {"max_replicated_logs_to_keep", highRangeNonZeroSetting},
    {"max_replicated_merges_in_queue",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 100)); },
         {"0", "1", "2", "8", "10", "100"},
         false)},
    {"max_replicated_merges_with_ttl_in_queue",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 100)); },
         {"0", "1", "2", "8", "10", "100"},
         false)},
    {"max_replicated_mutations_in_queue",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 100)); },
         {"0", "1", "2", "8", "10", "100"},
         false)},
    {"max_replicated_sends_network_bandwidth", bytesRangeSetting},
    {"max_row_mask_update_coalescing_ast_bytes", bytesRangeSetting},
    {"max_row_mask_update_coalescing_commands", rowsRangeSetting},
    {"max_row_mask_update_coalescing_key_bytes", bytesRangeSetting},
    {"max_row_mask_update_coalescing_keys", rowsRangeSetting},
    {"max_shared_typed_paths_to_store_separately_in_compact_parts",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 1024)); },
         {"0", "1", "2", "8", "1024"},
         false)},
    {"max_suspicious_broken_parts", highRangeSetting},
    {"max_suspicious_broken_parts_bytes", bytesRangeSetting},
    {"max_table_size_bytes_compressed", bytesRangeSetting},
    {"max_table_size_bytes_uncompressed", bytesRangeSetting},
    {"max_table_size_rows", rowsRangeSetting},
    {"max_uncompressed_bytes_in_patches", bytesRangeSetting},
    {"merge_checkpoints_min_bytes", bytesRangeSetting},
    {"merge_checkpoints_min_interval_seconds",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.3, 0, 120)); }, {}, false)},
    {"merge_max_block_size", highRangeNonZeroSetting},
    {"merge_max_block_size_bytes", bytesRangeSetting},
    {"merge_max_bytes_to_prewarm_cache", bytesRangeSetting},
    {"merge_max_dynamic_subcolumns_in_compact_part",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 100)); },
         {"0", "1", "2", "8", "10", "100"},
         false)},
    {"merge_max_dynamic_subcolumns_in_wide_part",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 100)); },
         {"0", "1", "2", "8", "10", "100"},
         false)},
    {"merge_memory_estimate_per_source_part_column", bytesRangeSetting},
    {"merge_selecting_sleep_ms", highRangeSetting},
    {"merge_selecting_sleep_slowdown_factor",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 1.0, 4.0)); }, {}, false)},
    {"merge_selector_base",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 0.0, 8.0)); }, {}, false)},
    {"merge_selector_blurry_base_scale_factor", highRangeSetting},
    {"merge_selector_enable_heuristic_to_lower_max_parts_to_merge_at_once", trueOrFalseSetting},
    {"merge_selector_enable_heuristic_to_remove_small_parts_at_right", trueOrFalseSetting},
    {"merge_selector_heuristic_to_lower_max_parts_to_merge_at_once_exponent",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 100)); },
         {"0", "1", "2", "8", "10", "100"},
         false)},
    {"merge_selector_min_age_to_disable_right_tail_heuristic",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 0, 60)); },
         {"0", "1", "5", "10"},
         false)},
    {"merge_selector_small_parts_max_age",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "1", "600", "3600"};
             return rg.pickRandomly(choices);
         },
         {"0", "1", "600", "3600"},
         false)},
    {"merge_selector_small_parts_min_count",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"0", "1", "2", "10"};
             return rg.pickRandomly(choices);
         },
         {"0", "1", "2", "10"},
         false)},
    {"merge_selector_small_parts_threshold", bytesRangeSetting},
    {"merge_selector_window_size", rowsRangeSetting},
    {"merge_text_indexes_and_projections_on_delete_only_merges", trueOrFalseSetting},
    {"merge_total_max_bytes_to_prewarm_cache", bytesRangeSetting},
    {"merge_tree_clear_old_parts_interval_seconds", highRangeSetting},
    {"merge_tree_clear_old_temporary_directories_interval_seconds", highRangeSetting},
    {"merge_use_batch_sorting_queue", trueOrFalseSetting},
    {"merge_with_recompression_ttl_timeout", highRangeSetting},
    {"merge_with_ttl_timeout", highRangeSetting},
    {"min_absolute_delay_to_close", highRangeSetting},
    {"min_age_to_force_merge_on_partition_only", trueOrFalseSetting},
    {"min_age_to_force_merge_seconds",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 0, 60)); },
         {"0", "1", "5", "10"},
         false)},
    {"min_bytes_for_compact_part", bytesRangeSetting},
    {"min_bytes_for_full_part_storage", bytesRangeSetting},
    {"min_bytes_for_full_part_storage_on_object_storage", bytesRangeSetting},
    {"min_bytes_for_object_shared_data_main_serialization_version",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.3, 0, UINT32_C(100) * UINT32_C(1024) * UINT32_C(1024))); },
         {"0", "1"},
         false)},
    {"min_bytes_for_wide_part",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         { return std::to_string(rg.thresholdGenerator<uint64_t>(0.4, 0.2, 0, UINT32_C(10) * UINT32_C(1024) * UINT32_C(1024))); },
         {"0", "1"},
         false)},
    {"min_bytes_to_prewarm_caches", bytesRangeSetting},
    {"min_bytes_to_rebalance_partition_over_jbod", bytesRangeSetting},
    {"min_columns_to_activate_adaptive_write_buffer",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 100)); },
         {"0", "1", "2", "8", "10", "100"},
         false)},
    {"min_compress_block_size", bytesRangeSetting},
    {"min_compressed_bytes_to_fsync_after_fetch", bytesRangeSetting},
    {"min_compressed_bytes_to_fsync_after_merge", bytesRangeSetting},
    {"min_delay_to_insert_ms", highRangeSetting},
    {"min_delay_to_mutate_ms", highRangeSetting},
    {"min_index_granularity_bytes", bytesRangeSetting},
    {"min_level_for_full_part_storage",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 10)); },
         {"0", "1"},
         false)},
    {"min_level_for_wide_part",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 10)); },
         {"0", "1"},
         false)},
    {"min_marks_to_honor_max_concurrent_queries", highRangeSetting},
    {"min_merge_bytes_to_use_direct_io", bytesRangeSetting},
    {"min_parts_to_merge_at_once",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 128)); },
         {"0", "1"},
         false)},
    {"min_partition_age_to_force_merge_seconds",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 0, 60)); },
         {"0", "1", "5", "10"},
         false)},
    {"min_relative_delay_to_close", highRangeSetting},
    {"min_relative_delay_to_measure", highRangeSetting},
    {"min_replicated_logs_to_keep", highRangeSetting},
    {"min_rows_for_compact_part", rowsRangeSetting},
    {"min_rows_for_full_part_storage",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 1000)); },
         {"0", "1"},
         false)},
    {"min_rows_for_wide_part",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.4, 0.2, 0, UINT32_C(8192))); },
         {"0", "1"},
         false)},
    {"min_rows_to_fsync_after_merge",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 1000)); },
         {"0", "1"},
         false)},
    {"non_replicated_deduplication_window", rowsRangeSetting},
    {"notify_newest_block_number", trueOrFalseSetting},
    {"nullable_serialization_version",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'basic'", "'allow_sparse'", "'compact_null_map'"};
             return rg.pickRandomly(choices);
         },
         {"'basic'", "'allow_sparse'"},
         false)},
    {"number_of_free_entries_in_pool_to_execute_mutation",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 30)); }, {}, false)},
    {"number_of_free_entries_in_pool_to_execute_optimize_entire_partition",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 30)); }, {}, false)},
    {"number_of_free_entries_in_pool_to_lower_max_size_of_merge",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 20)); }, {}, false)},
    {"number_of_mutations_to_delay",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 10, 1000)); },
         {},
         false)},
    {"number_of_mutations_to_throw",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 20, 2000)); },
         {},
         false)},
    {"number_of_partitions_to_consider_for_merge", highRangeSetting},
    {"object_serialization_version",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'v1'", "'v2'", "'v3'"};
             return rg.pickRandomly(choices);
         },
         {"'v1'", "'v2'", "'v3'"},
         false)},
    {"object_shared_data_buckets_for_compact_part", bucketsRangeNonZeroSetting},
    {"object_shared_data_buckets_for_wide_part", bucketsRangeNonZeroSetting},
    {"object_shared_data_max_paths_in_statistics", CHSetting(rowsRangeNonZero, {"1", "2", "16", "1024", "10000"}, false)},
    {"object_shared_data_serialization_version",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'map'", "'map_with_buckets'", "'advanced'", "'advanced_chunked'"};
             return rg.pickRandomly(choices);
         },
         {"'map'", "'map_with_buckets'", "'advanced'", "'advanced_chunked'"},
         false)},
    {"object_shared_data_serialization_version_for_small_parts",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'map'", "'map_with_buckets'", "'advanced'", "'advanced_chunked'"};
             return rg.pickRandomly(choices);
         },
         {"'map'", "'map_with_buckets'", "'advanced'", "'advanced_chunked'"},
         false)},
    {"object_shared_data_target_chunk_rows",
     CHSetting(rowsRangeNonZero, {"1", "2", "4", "8", "32", "64", "1024", "2048", "4096", "16384"}, false)},
    {"object_typed_shared_data_serialization_version",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return rg.nextBool() ? "'v1'" : "'v2'"; }, {"'v1'", "'v2'"}, false)},
    {"old_parts_lifetime",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 10, 8 * 60)); },
         {},
         false)},
    {"optimize_row_order", trueOrFalseSetting},
    {"optimize_row_order_if_no_order_by", trueOrFalseSetting},
    {"packed_skip_index_max_bytes", bytesRangeSetting},
    {"part_minmax_index_columns",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'partition_key_only'", "'with_block_number_offset'"};
             return rg.pickRandomly(choices);
         },
         {"'partition_key_only'", "'with_block_number_offset'"},
         false)},
    {"part_moves_between_shards_delay_seconds", highRangeSetting},
    {"part_moves_between_shards_enable", highRangeSetting},
    {"parts_to_delay_insert", highRangeSetting},
    {"parts_to_throw_insert", highRangeSetting},
    {"patch_parts_version",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'v1'", "'v2'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"persist_ttl_merge_times", trueOrFalseSetting},
    {"prefer_fetch_merged_part_size_threshold", bytesRangeSetting},
    {"prefer_fetch_merged_part_time_threshold", highRangeSetting},
    {"prewarm_mark_cache", trueOrFalseSetting},
    {"prewarm_primary_key_cache", trueOrFalseSetting},
    {"prewarm_statistics_cache", trueOrFalseSetting},
    {"primary_key_compress_block_size", highRangeNonZeroSetting},
    {"primary_key_lazy_load", trueOrFalseSetting},
    {"primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns", probRangeSetting},
    {"propagate_types_serialization_versions_to_nested_types", trueOrFalseSetting},
    {"ratio_of_defaults_for_sparse_serialization", CHSetting(probRange, {"0", "0.0001", "0.001", "0.003", "0.005", "0.01", "0.1"}, false)},
    {"reduce_blocking_parts_sleep_ms", highRangeSetting},
    {"refresh_parts_interval",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 5)); },
         {"0", "1", "2", "5"},
         false)},
    {"remote_fs_execute_merges_on_single_replica_time_threshold", highRangeSetting},
    {"remote_fs_zero_copy_path_compatible_mode", trueOrFalseSetting},
    {"remove_empty_parts", trueOrFalseSetting},
    {"remove_rolled_back_parts_immediately", trueOrFalseSetting},
    {"remove_unused_patch_parts", trueOrFalseSetting},
    {"replace_long_file_name_to_hash", trueOrFalseSetting},
    {"replicated_can_become_leader", trueOrFalseSetting},
    {"replicated_deduplication_window",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 1000)); }, {}, false)},
    {"replicated_deduplication_window_seconds",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 3600)); }, {}, false)},
    {"replicated_fetches_min_part_level",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 10)); },
         {"0", "1", "2", "4"},
         false)},
    {"replicated_fetches_min_part_level_timeout_seconds",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 600)); },
         {"0", "60", "300"},
         false)},
    {"replicated_max_mutations_in_one_entry",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 10000)); },
         {},
         false)},
    {"replicated_max_ratio_of_wrong_parts", probRangeSetting},
    {"search_orphaned_parts_disks",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'none'", "'local'", "'any'"};
             return rg.pickRandomly(choices);
         },
         {"'none'", "'local'", "'any'"},
         false)},
    {"serialization_info_version",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'basic'", "'with_types'", "'with_missing_columns'"};
             return rg.pickRandomly(choices);
         },
         {"'basic'", "'with_types'", "'with_missing_columns'"},
         false)},
    {"serialization_spill_error_mode",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return rg.nextBool() ? "'throw'" : "'skip'"; }, {"'throw'", "'skip'"}, false)},
    {"serialization_spill_max_bytes_to_buffer", bytesRangeSetting},
    {"serialization_spill_max_temporary_data_size", bytesRangeSetting},
    {"serialization_spill_to_part_disk_only", trueOrFalseSetting},
    {"serialize_statistics_bounds_with_column_type", trueOrFalseSetting},
    {"share_nested_offsets", trueOrFalseSetting},
    {"shared_merge_tree_activate_coordinated_merges_tasks", trueOrFalseSetting},
    {"shared_merge_tree_blobs_list_inline_file_max_bytes", bytesRangeSetting},
    {"shared_merge_tree_create_per_replica_metadata_nodes", trueOrFalseSetting},
    {"shared_merge_tree_disable_merges_and_mutations_assignment", trueOrFalseSetting},
    {"shared_merge_tree_empty_partition_lifetime", highRangeSetting},
    {"shared_merge_tree_enable_automatic_empty_partitions_cleanup", trueOrFalseSetting},
    {"shared_merge_tree_enable_coordinated_merges", trueOrFalseSetting},
    {"shared_merge_tree_enable_keeper_parts_extra_data", trueOrFalseSetting},
    {"shared_merge_tree_enable_outdated_parts_check", trueOrFalseSetting},
    {"shared_merge_tree_idle_parts_update_seconds", highRangeSetting},
    {"shared_merge_tree_inactive_replica_cutoff_seconds", highRangeSetting},
    {"shared_merge_tree_initial_parts_update_backoff_ms", highRangeSetting},
    {"shared_merge_tree_interserver_http_connection_timeout_ms", highRangeSetting},
    {"shared_merge_tree_interserver_http_timeout_ms", highRangeSetting},
    {"shared_merge_tree_leader_update_period_random_add_seconds", highRangeSetting},
    {"shared_merge_tree_leader_update_period_seconds", highRangeSetting},
    {"shared_merge_tree_max_noop_updates_from_leader",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 100)); }, {}, false)},
    {"shared_merge_tree_max_outdated_parts_to_process_at_once", highRangeSetting},
    {"shared_merge_tree_max_parts_update_backoff_ms", highRangeSetting},
    {"shared_merge_tree_max_parts_update_leaders_in_total", highRangeSetting},
    {"shared_merge_tree_max_parts_update_leaders_per_az", highRangeSetting},
    {"shared_merge_tree_max_replicas_for_parts_deletion", highRangeSetting},
    {"shared_merge_tree_max_replicas_to_merge_parts_for_each_parts_range", highRangeSetting},
    {"shared_merge_tree_max_suspicious_broken_parts", rowsRangeSetting},
    {"shared_merge_tree_max_suspicious_broken_parts_bytes", bytesRangeSetting},
    {"shared_merge_tree_memo_ids_remove_timeout_seconds", highRangeSetting},
    {"shared_merge_tree_merge_coordinator_distribution_algorithm",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return rg.nextBool() ? "'water_filling'" : "'sainte_lague'"; },
         {"'water_filling'", "'sainte_lague'"},
         false)},
    {"shared_merge_tree_merge_coordinator_election_check_period_ms", highRangeSetting},
    {"shared_merge_tree_merge_coordinator_factor", highRangeSetting},
    {"shared_merge_tree_merge_coordinator_fetch_fresh_metadata_period_ms", highRangeSetting},
    {"shared_merge_tree_merge_coordinator_max_merge_request_size", highRangeSetting},
    {"shared_merge_tree_merge_coordinator_max_period_ms", highRangeSetting},
    {"shared_merge_tree_merge_coordinator_merges_prepare_count", highRangeSetting},
    {"shared_merge_tree_merge_coordinator_min_period_ms", highRangeSetting},
    {"shared_merge_tree_merge_worker_fast_timeout_ms", highRangeSetting},
    {"shared_merge_tree_merge_worker_regular_timeout_ms", highRangeSetting},
    {"shared_merge_tree_metadata_cache_hint_receive_timeout_ms",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 5000)); }, {}, false)},
    {"shared_merge_tree_outdated_parts_group_size", rowsRangeSetting},
    {"shared_merge_tree_partitions_hint_ratio_to_reload_merge_pred_for_mutations", probRangeSetting},
    {"shared_merge_tree_parts_load_batch_size",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 128)); },
         {"0", "1", "2", "8", "10", "100"},
         false)},
    {"shared_merge_tree_parts_update_leader_tables_budget_factor",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 0.0, 4.0)); }, {}, false)},
    {"shared_merge_tree_postpone_next_merge_for_locally_merged_parts_ms", highRangeSetting},
    {"shared_merge_tree_postpone_next_merge_for_locally_merged_parts_rows_threshold", rowsRangeSetting},
    {"shared_merge_tree_range_for_merge_window_size", highRangeNonZeroSetting},
    {"shared_merge_tree_read_virtual_parts_from_leader", trueOrFalseSetting},
    {"shared_merge_tree_replica_set_max_lifetime_seconds",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 600)); },
         {"0", "60", "300"},
         false)},
    {"shared_merge_tree_try_fetch_part_in_memory_data_from_replicas", trueOrFalseSetting},
    {"shared_merge_tree_try_fetch_part_in_memory_data_from_replicas_on_startup", trueOrFalseSetting},
    {"shared_merge_tree_update_replica_flags_delay_ms", highRangeSetting},
    {"shared_merge_tree_use_blobs_list_for_parts", trueOrFalseSetting},
    {"shared_merge_tree_use_metadata_hints_cache", trueOrFalseSetting},
    {"shared_merge_tree_use_outdated_parts_compact_format", trueOrFalseSetting},
    {"shared_merge_tree_use_too_many_parts_count_from_virtual_parts", trueOrFalseSetting},
    {"shared_merge_tree_use_zookeeper_connection_pool", trueOrFalseSetting},
    {"shared_merge_tree_virtual_parts_discovery_batch", rowsRangeSetting},
    {"shared_merge_tree_virtual_parts_partition_atomic_discovery", trueOrFalseSetting},
    {"simultaneous_parts_removal_limit",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 128)); },
         {"0", "1", "2", "8", "10", "100"},
         false)},
    {"skip_empty_columns_on_insert", trueOrFalseSetting},
    {"sleep_before_commit_local_part_in_replicated_table_ms", shortSleepMsSetting},
    {"sleep_before_loading_outdated_parts_ms", shortSleepMsSetting},
    {"string_serialization_version",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'single_stream'", "'with_size_stream'"};
             return rg.pickRandomly(choices);
         },
         {"'single_stream'", "'with_size_stream'"},
         false)},
    {"table_disk", trueOrFalseSetting},
    {"table_readonly", trueOrFalseSetting},
    {"temporary_directories_lifetime", highRangeSetting},
    {"text_index_dictionary_block_frontcoding_compression", trueOrFalseSetting},
    {"text_index_dictionary_block_size", highRangeNonZeroSetting},
    {"text_index_max_memory_usage_before_flush", bytesRangeNonZeroSetting},
    {"text_index_max_processed_tokens_before_flush", highRangeNonZeroSetting},
    {"text_index_posting_list_block_size", bytesRangeNonZeroSetting},
    {"text_index_posting_list_codec",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'none'", "'bitpacking'", "'pfor'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"text_index_serialization_version",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'v0_initial'", "'v1_with_codec'", "'v2_with_positions'", "'v3_with_scoring'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"try_fetch_recompressed_part_timeout", highRangeSetting},
    {"ttl_group_by_only_fully_expired_parts", trueOrFalseSetting},
    {"ttl_only_drop_parts", trueOrFalseSetting},
    {"unique_key_conflict_action",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'overwrite'", "'ignore'", "'abort'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"use_adaptive_write_buffer_for_dynamic_subcolumns", trueOrFalseSetting},
    {"use_adaptive_write_buffer_for_skip_indexes", trueOrFalseSetting},
    {"use_compact_variant_discriminators_serialization", trueOrFalseSetting},
    {"use_const_adaptive_granularity", trueOrFalseSetting},
    {"use_object_shared_data_serialization_version_for_small_parts_on_insert", trueOrFalseSetting},
    {"use_primary_key_cache", trueOrFalseSetting},
    {"vertical_merge_algorithm_min_bytes_to_activate", bytesRangeSetting},
    {"vertical_merge_algorithm_min_columns_to_activate",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 16)); },
         {"0", "1"},
         false)},
    {"vertical_merge_algorithm_min_rows_to_activate", rowsRangeSetting},
    {"vertical_merge_optimize_lightweight_delete", trueOrFalseSetting},
    {"vertical_merge_optimize_ttl_delete", trueOrFalseSetting},
    {"vertical_merge_remote_filesystem_prefetch", trueOrFalseSetting},
    {"wait_for_unique_parts_send_before_shutdown_ms", highRangeSetting},
    {"write_marks_for_substreams_in_compact_parts", trueOrFalseSetting},
    {"zero_copy_concurrent_part_removal_max_postpone_ratio", probRangeSetting},
    {"zero_copy_concurrent_part_removal_max_split_times", highRangeSetting},
    {"zero_copy_merge_mutation_min_parts_size_sleep_before_lock", bytesRangeSetting},
    {"zero_copy_merge_mutation_min_parts_size_sleep_no_scale_before_lock", bytesRangeSetting},
    {"zookeeper_session_expiration_check_period", highRangeSetting}};

std::unordered_map<TableEngineValues, std::unordered_map<String, CHSetting>> allTableSettings;

std::unordered_map<TableEngineValues, std::unordered_map<String, CHSetting>> oracleTableSettings;

std::unordered_map<TableEngineValues, std::unordered_map<String, CHSetting>> allColumnSettings;

std::unordered_map<DictionaryLayouts, std::unordered_map<String, CHSetting>> allDictionaryLayoutSettings;

std::unordered_map<String, CHSetting> restoreSettings
    = {{"allow_azure_native_copy", trueOrFalseSettingNoOracle},
       {"allow_different_database_def", trueOrFalseSettingNoOracle},
       {"allow_different_table_def", trueOrFalseSettingNoOracle},
       {"allow_non_empty_tables", trueOrFalseSettingNoOracle},
       {"allow_s3_native_copy", trueOrFalseSettingNoOracle},
       {"async", trueOrFalseSettingNoOracle},
       {"internal", trueOrFalseSettingNoOracle},
       {"restore_access_entities_with_current_grants", trueOrFalseSettingNoOracle},
       {"restore_broken_parts_as_detached", trueOrFalseSettingNoOracle},
       {"skip_unresolved_access_dependencies", trueOrFalseSettingNoOracle},
       {"structure_only", trueOrFalseSettingNoOracle},
       {"update_access_entities_dependents", trueOrFalseSettingNoOracle},
       {"use_same_password_for_base_backup", trueOrFalseSettingNoOracle},
       {"use_same_s3_credentials_for_base_backup", trueOrFalseSettingNoOracle}};

std::unordered_map<String, CHSetting> backupSettings
    = {{"allow_azure_native_copy", trueOrFalseSettingNoOracle},
       {"allow_backup_broken_projections", trueOrFalseSettingNoOracle},
       {"allow_checksums_from_remote_paths", trueOrFalseSettingNoOracle},
       {"allow_s3_native_copy", trueOrFalseSettingNoOracle},
       {"async", trueOrFalseSettingNoOracle},
       {"azure_attempt_to_create_container", trueOrFalseSettingNoOracle},
       {"backup_data_from_refreshable_materialized_view_targets", trueOrFalseSettingNoOracle},
       {"check_parts", trueOrFalseSettingNoOracle},
       {"check_projection_parts", trueOrFalseSettingNoOracle},
       {"compression_method",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings methods = {"'none'", "'lz4'", "'zstd'", "'gzip'", "'deflate'"};
                return rg.pickRandomly(methods);
            },
            {},
            false)},
       {"decrypt_files_from_encrypted_disks", trueOrFalseSettingNoOracle},
       {"deduplicate_files", trueOrFalseSettingNoOracle},
       {"experimental_lightweight_snapshot", trueOrFalseSettingNoOracle},
       {"internal", trueOrFalseSettingNoOracle},
       {"read_from_filesystem_cache", trueOrFalseSettingNoOracle},
       {"s3_storage_class", CHSetting([](RandomGenerator &, FuzzConfig &) { return "'STANDARD'"; }, {}, false)},
       {"structure_only", trueOrFalseSettingNoOracle},
       {"use_same_s3_credentials_for_base_backup", trueOrFalseSettingNoOracle},
       {"write_access_entities_dependents", trueOrFalseSettingNoOracle}};

/// Filled from `mergeTreeTableSettings` in `loadFuzzerTableSettings`
std::unordered_map<String, CHSetting> projectionSettings;

std::unordered_map<String, CHSetting> refreshSettings
    = {{"all_replicas", trueOrFalseSettingNoOracle},
       /// Off stops the refreshes, so mostly on
       {"allow_refresh", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return rg.nextSmallNumber() < 3 ? "0" : "1"; }, {}, false)},
       {"refresh_retries", highRangeSetting},
       {"refresh_retry_initial_backoff_ms", highRangeSetting},
       {"refresh_retry_max_backoff_ms", highRangeSetting}};

/// Layout setting generators stay within the ranges the server accepts, and small enough not to overwhelm it
static const auto flatArraySizeSetting = CHSetting(
    [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, UINT32_C(1000000))); },
    {},
    false);

static std::unordered_map<String, CHSetting> flatLayoutSettings
    = {{"INITIAL_ARRAY_SIZE", flatArraySizeSetting}, {"MAX_ARRAY_SIZE", flatArraySizeSetting}};

static const auto shardLoadQueueBacklogSetting = CHSetting(
    [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, UINT32_C(100000))); },
    {},
    false);

static const auto shardsSetting
    = CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(1, 16)); }, {}, false);

static std::unordered_map<String, CHSetting> hashedLayoutSettings
    = {{"MAX_LOAD_FACTOR", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return rg.nextBool() ? "0.5" : "0.99"; }, {}, false)},
       /// Obsolete, only logs a warning
       {"PREALLOCATE", trueOrFalseSettingNoOracle},
       {"SHARD_LOAD_QUEUE_BACKLOG", shardLoadQueueBacklogSetting},
       {"SHARDS", shardsSetting}};

static std::unordered_map<String, CHSetting> hashedArrayLayoutSettings
    = {{"SHARD_LOAD_QUEUE_BACKLOG", shardLoadQueueBacklogSetting}, {"SHARDS", shardsSetting}};

static std::unordered_map<String, CHSetting> rangeHashedLayoutSettings = {
    {"CONVERT_NULL_RANGE_BOUND_TO_OPEN", trueOrFalseSettingNoOracle},
    {"RANGE_LOOKUP_STRATEGY", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return rg.nextBool() ? "'min'" : "'max'"; }, {}, false)}};

/// The index polygon layouts. Each level of depth splits a cell into 16: depth 10 with `MIN_INTERSECTIONS 0` takes over 25 GB
/// for 200 polygons, and ignores `max_memory_usage`
static std::unordered_map<String, CHSetting> polygonIndexLayoutSettings
    = {{"MAX_DEPTH", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 6)); }, {}, false)},
       {"MIN_INTERSECTIONS",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings values = {"0", "1", "2", "5", "10"};
                return rg.pickRandomly(values);
            },
            {},
            false)}};

/// Also used by SSD cache layouts, whose storage settings are generated together in `generateNextCreateDictionary`
static std::unordered_map<String, CHSetting> cachedLayoutSettings = {
    {"ALLOW_READ_EXPIRED_KEYS", trueOrFalseSettingNoOracle},
    {"MAX_THREADS_FOR_UPDATES",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         { return std::to_string(rg.randomInt<uint32_t>(1, std::max<uint32_t>(1, std::thread::hardware_concurrency()))); },
         {},
         false)},
    {"MAX_UPDATE_QUEUE_SIZE",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, UINT32_C(100000))); },
         {},
         false)},
    {"QUERY_WAIT_TIMEOUT_MILLISECONDS",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, UINT32_C(60000))); },
         {},
         false)},
    {"STRICT_MAX_LIFETIME_SECONDS", CHSetting(highRange, {}, false)},
    {"UPDATE_QUEUE_PUSH_TIMEOUT_MILLISECONDS",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 10, UINT32_C(10000))); },
         {},
         false)}};

static std::unordered_map<String, CHSetting> ipTreeLayoutSettings = {{"ACCESS_TO_KEY_FROM_ATTRIBUTES", trueOrFalseSettingNoOracle}};

static std::unordered_map<String, CHSetting> dataLakeSettings = {{"delta_lake_read_through_object_storage", trueOrFalseSetting}};

static const auto icebergSecondsSetting = CHSetting(
    [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.3, 0.2, 0, 10800)); }, {}, false);

/// The compaction, snapshot lease and metadata prefetch settings are the ones `ALTER TABLE ... MODIFY SETTING` can change
static std::unordered_map<String, CHSetting> icebergTableOnlySettings
    = {{"allow_experimental_cleanup_old_data_files_compaction", trueOrFalseSetting},
       {"allow_iceberg_compaction", trueOrFalseSetting},
       {"iceberg_compaction_data_cleanup", icebergSecondsSetting},
       {"iceberg_compaction_delay_bias", icebergSecondsSetting},
       {"iceberg_compaction_lock_lease_seconds", icebergSecondsSetting},
       {"iceberg_compaction_max_bytes_in_data_file", bytesRangeSetting},
       {"iceberg_compaction_max_download_threads",
        CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(1, 8)); }, {}, false)},
       {"iceberg_compaction_max_parsing_threads",
        CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(1, 8)); }, {}, false)},
       {"iceberg_compaction_max_rows_in_data_file", rowsRangeSetting},
       {"iceberg_compaction_parquet_memory_high_watermark", bytesRangeNonZeroSetting},
       {"iceberg_compaction_parquet_row_group_size_bytes", bytesRangeNonZeroSetting},
       {"iceberg_compaction_vertical_merge", trueOrFalseSetting},
       {"iceberg_compaction_vertical_merge_min_bytes_to_activate", bytesRangeSetting},
       {"iceberg_compaction_vertical_merge_min_columns_to_activate",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 16)); },
            {},
            false)},
       {"iceberg_compaction_vertical_merge_min_rows_to_activate", rowsRangeSetting},
       {"iceberg_compaction_vertical_merge_range_rows", CHSetting(rowsRangeNonZero, {}, false)},
       {"iceberg_data_file_size_lower_threshold_compaction", bytesRangeSetting},
       {"iceberg_data_file_size_upper_threshold_compaction", bytesRangeSetting},
       {"iceberg_format_version",
        CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(1, 3)); }, {"1", "2", "3"}, false)},
       {"iceberg_max_number_datafiles_to_compact", rowsRangeSetting},
       /// Pins an early metadata file (relative to the table path): ClickHouse and the Hadoop catalog name them `v<N>`
       {"iceberg_metadata_file_path",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &) { return fmt::format("'metadata/v{}.metadata.json'", rg.randomInt<uint32_t>(1, 3)); },
            {},
            false)},
       {"iceberg_metadata_async_prefetch_period_ms",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"0", "1", "100", "1000", "60000"};
                return rg.pickRandomly(choices);
            },
            {},
            false)},
       /// A UUID no metadata file has, so the table can't be read
       {"iceberg_metadata_table_uuid",
        CHSetting([](RandomGenerator & rg, FuzzConfig &) { return "'" + rg.nextUUID() + "'"; }, {}, false)},
       {"iceberg_outdated_snapshot_lifetime_seconds", icebergSecondsSetting},
       {"iceberg_read_with_snapshot_lease", trueOrFalseSetting},
       {"iceberg_recent_metadata_file_by_last_updated_ms_field", trueOrFalseSetting},
       {"iceberg_snapshot_lease_seconds",
        CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(1, 600)); }, {}, false)},
       {"iceberg_use_version_hint", trueOrFalseSetting}};

static std::unordered_map<String, CHSetting> paimonSettings = {
    {"paimon_incremental_read", trueOrFalseSetting},
    {"paimon_incremental_read_append_overwrite", trueOrFalseSetting},
    {"paimon_metadata_refresh_interval_sec",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 120)); }, {"0", "1", "30", "60"}, false)},
    {"paimon_keeper_path",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'/clickhouse/paimon/{database}/{table}'", "'/clickhouse/paimon/{uuid}'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"paimon_replica_name",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'{replica}'", "'r1'", "'r2'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)}};

static std::unordered_map<String, CHSetting> fileTableSettings
    = {{"engine_file_allow_create_multiple_files", trueOrFalseSettingNoOracle},
       {"engine_file_empty_if_not_exists", trueOrFalseSettingNoOracle},
       {"engine_file_skip_empty_files", trueOrFalseSettingNoOracle},
       {"engine_file_truncate_on_insert", trueOrFalseSettingNoOracle},
       {"storage_file_read_method",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"'read'", "'pread'", "'mmap'"};
                return rg.pickRandomly(choices);
            },
            {"'read'", "'pread'", "'mmap'"},
            false)}};

static std::unordered_map<String, CHSetting> distributedTableSettings
    = {{"background_insert_batch", trueOrFalseSetting},
       {"background_insert_split_batch_on_failure", trueOrFalseSetting},
       {"flush_on_detach", trueOrFalseSetting},
       {"fsync_after_insert", trueOrFalseSetting},
       {"fsync_directories", trueOrFalseSetting},
       {"max_delay_to_insert", highRangeNonZeroSetting},
       {"skip_unavailable_shards", trueOrFalseSetting},
       {"skip_unavailable_shards_mode",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices
                    = {"'unavailable'", "'unavailable_or_table_missing'", "'unavailable_or_exception_before_processing'"};
                return rg.pickRandomly(choices);
            },
            {"'unavailable'", "'unavailable_or_table_missing'", "'unavailable_or_exception_before_processing'"},
            false)}};

static std::unordered_map<String, CHSetting> memoryTableSettings
    = {{"min_bytes_to_keep", CHSetting(bytesRange, {}, false)},
       {"max_bytes_to_keep", CHSetting(bytesRange, {}, false)},
       {"min_rows_to_keep", CHSetting(rowsRange, {}, false)},
       {"max_rows_to_keep", CHSetting(rowsRange, {}, false)},
       {"compress", trueOrFalseSetting}};

static std::unordered_map<String, CHSetting> setTableSettings = {{"persistent", trueOrFalseSettingNoOracle}};

static std::unordered_map<String, CHSetting> joinTableSettings = {{"persistent", trueOrFalseSettingNoOracle}};

static std::unordered_map<String, CHSetting> executableTableSettings = {
    {"check_exit_code", trueOrFalseSetting},
    {"command_read_timeout", highRangeSetting},
    {"command_termination_timeout", highRangeSetting},
    {"command_write_timeout", highRangeSetting},
    {"max_command_execution_time", highRangeSetting},
    {"pool_size", highRangeSetting},
    {"send_chunk_header", trueOrFalseSetting},
    {"stderr_reaction",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'none'", "'log'", "'log_first'", "'log_last'", "'throw'"};
             return rg.pickRandomly(choices);
         },
         {"'none'", "'log'", "'log_first'", "'log_last'", "'throw'"},
         false)},
};

static std::unordered_map<String, CHSetting> hiveTableSettings = {
    {"enable_orc_file_minmax_index", trueOrFalseSetting},
    {"enable_orc_stripe_minmax_index", trueOrFalseSetting},
    {"enable_parquet_rowgroup_minmax_index", trueOrFalseSetting},
};

static std::unordered_map<String, CHSetting> ytsaurusTableSettings = {
    {"check_table_schema", trueOrFalseSetting},
    {"enable_heavy_proxy_redirection", trueOrFalseSetting},
    {"encode_utf8", trueOrFalseSetting},
    {"force_read_table", trueOrFalseSetting},
    {"input_row_limit", highRangeSetting},
    {"max_streams", highRangeNonZeroSetting},
    {"min_rows_for_spawn_stream", rowsRangeSetting},
    {"output_row_limit", highRangeSetting},
    {"skip_unknown_columns", trueOrFalseSetting},
    {"transaction_timeout_ms", highRangeSetting},
    {"use_lock", trueOrFalseSetting},
};

static std::unordered_map<String, CHSetting> embeddedRocksDBTableSettings = {
    {"optimize_for_bulk_insert", trueOrFalseSetting},
    {"bulk_insert_block_size", highRangeSetting},
};

static std::unordered_map<String, CHSetting> mySQLTableSettings = {
    {"connection_pool_size",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(UINT32_C(1) << rg.randomInt<uint32_t>(0, 6)); }, {}, false)},
    {"connection_max_tries",
     CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(1, 16)); }, {}, false)},
    {"connection_auto_close", trueOrFalseSettingNoOracle},
    {"enable_compression", trueOrFalseSetting}};

static std::unordered_map<String, CHSetting> kafkaTableSettings
    = {{"kafka_schema_registry_skip_bytes",
        CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 512)); }, {}, false)},
       {"kafka_num_consumers",
        CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(1, 32)); }, {}, false)},
       {"kafka_max_block_size", CHSetting(highRange, {}, false)},
       {"kafka_skip_broken_messages", CHSetting(highRange, {}, false)},
       {"kafka_commit_every_batch", trueOrFalseSetting},
       {"kafka_client_id",
        CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 16)); }, {}, false)},
       {"kafka_poll_max_batch_size", CHSetting(highRange, {}, false)},
       {"kafka_thread_per_consumer", threadSetting},
       {"kafka_handle_error_mode",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"'default'", "'stream'", "'dead_letter_queue'"};
                return rg.pickRandomly(choices);
            },
            {"'default'", "'stream'", "'dead_letter_queue'"},
            false)},
       {"kafka_commit_on_select", trueOrFalseSetting},
       {"kafka_max_rows_per_message", CHSetting(rowsRangeNonZero, {}, false)},
       {"kafka_compression_codec",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"''", "'none'", "'gzip'", "'snappy'", "'lz4'", "'zstd'"};
                return rg.pickRandomly(choices);
            },
            {"''", "'none'", "'gzip'", "'snappy'", "'lz4'", "'zstd'"},
            false)},
       {"kafka_compression_level",
        CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<int32_t>(-1, 12)); }, {}, false)},
       {"kafka_consumer_reschedule_ms", CHSetting(highRange, {}, false)},
       {"kafka_consumers_pool_ttl_ms", CHSetting(highRange, {}, false)},
       {"kafka_flush_interval_ms", CHSetting(highRange, {}, false)},
       {"kafka_poll_timeout_ms", CHSetting(highRange, {}, false)}};

static std::unordered_map<String, CHSetting> rabbitMQTableSettings
    = {{"rabbitmq_empty_queue_backoff_end_ms", CHSetting(highRange, {}, false)},
       {"rabbitmq_empty_queue_backoff_start_ms", CHSetting(highRange, {}, false)},
       {"rabbitmq_empty_queue_backoff_step_ms", CHSetting(highRange, {}, false)},
       {"rabbitmq_flush_interval_ms", CHSetting(highRange, {}, false)},
       {"rabbitmq_exchange_type",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"'direct'", "'fanout'", "'topic'", "'headers'"};
                return rg.pickRandomly(choices);
            },
            {"'direct'", "'fanout'", "'topic'", "'headers'"},
            false)},
       {"rabbitmq_num_consumers",
        CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(1, 8)); }, {}, false)},
       {"rabbitmq_num_queues",
        CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(1, 8)); }, {}, false)},
       {"rabbitmq_persistent", trueOrFalseSetting},
       {"rabbitmq_queue_settings_list",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                /// Queue arguments that drop or reject messages under the consumers
                static const DB::Strings choices
                    = {"'x-max-length=10'",
                       "'x-max-length-bytes=1000'",
                       "'x-message-ttl=1000'",
                       "'x-max-length=5,x-overflow=reject-publish'",
                       "'x-max-length=5,x-overflow=drop-head'",
                       "'x-queue-type=quorum'"};
                return rg.pickRandomly(choices);
            },
            {},
            false)},
       {"rabbitmq_vhost",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                /// Only `/` exists on the broker
                static const DB::Strings choices = {"'/'", "'v1'"};
                return rg.pickRandomly(choices);
            },
            {},
            false)},
       {"rabbitmq_skip_broken_messages", CHSetting(highRange, {}, false)},
       {"rabbitmq_max_block_size", CHSetting(highRange, {}, false)},
       {"rabbitmq_commit_on_select", trueOrFalseSetting},
       {"rabbitmq_max_rows_per_message", CHSetting(rowsRangeNonZero, {}, false)},
       {"rabbitmq_handle_error_mode",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"'default'", "'stream'", "'dead_letter_queue'"};
                return rg.pickRandomly(choices);
            },
            {"'default'", "'stream'", "'dead_letter_queue'"},
            false)}};

static std::unordered_map<String, CHSetting> natsTableSettings
    = {{"nats_flush_interval_ms", CHSetting(highRange, {}, false)},
       {"nats_secure", trueOrFalseSetting},
       {"nats_num_consumers",
        CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(1, 8)); }, {}, false)},
       {"nats_queue_group",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            { return rg.nextBool() ? String("''") : "'q" + std::to_string(rg.randomInt<uint32_t>(0, 3)) + "'"; },
            {},
            false)},
       {"nats_reconnect_wait", CHSetting(highRange, {}, false)},
       {"nats_startup_connect_tries",
        CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 5)); }, {}, false)},
       {"nats_skip_broken_messages", CHSetting(highRange, {}, false)},
       {"nats_max_block_size", CHSetting(highRange, {}, false)},
       {"nats_commit_on_select", trueOrFalseSetting},
       {"nats_max_rows_per_message", CHSetting(rowsRangeNonZero, {}, false)},
       {"nats_handle_error_mode",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &)
            {
                static const DB::Strings choices = {"'default'", "'stream'"};
                return rg.pickRandomly(choices);
            },
            {"'default'", "'stream'"},
            false)}};

static std::unordered_map<String, CHSetting> fileLogTableSettings = {{"poll_timeout_ms", CHSetting(highRange, {}, false)}};

static std::unordered_map<String, CHSetting> materializedPostgreSQLTableSettings
    = {{"materialized_postgresql_backoff_max_ms", CHSetting(highRange, {}, false)},
       {"materialized_postgresql_backoff_min_ms", CHSetting(highRange, {}, false)}};

static const auto timeSeriesSecondsSetting = CHSetting(
    [](RandomGenerator & rg, FuzzConfig &)
    {
        static const std::vector<uint64_t> choices = {0, 1, 60, 900, 3600, 86400, 345600};
        return std::to_string(rg.pickRandomly(choices));
    },
    {},
    false);

static const auto timeSeriesPartitionBySetting = CHSetting(
    [](RandomGenerator & rg, FuzzConfig &)
    {
        static const DB::Strings choices
            = {"'tuple()'", "'toStartOfHour(bucket)'", "'toStartOfDay(bucket)'", "'toStartOfWeek(bucket)'", "'toYYYYMM(bucket)'"};
        return rg.pickRandomly(choices);
    },
    {},
    false);

/// Most are pinned at CREATE, and several apply to some table versions only
static std::unordered_map<String, CHSetting> timeSeriesTableSettings = {
    {"aggregate_min_time_and_max_time", trueOrFalseSetting},
    {"filter_by_min_time_and_max_time", trueOrFalseSetting},
    {"id_generator",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'sipHash64(metric_name, tags)'", "'sipHash128(metric_name, tags)'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"id_type",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'UInt64'", "'UInt128'", "'UUID'", "'Tuple(UInt64, LowCardinality(UUID))'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"metric_families_deduplication_cache_expiration_seconds", timeSeriesSecondsSetting},
    {"metric_families_deduplication_cache_size_bytes", bytesRangeSetting},
    {"native_histogram_bucket_limit",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 200)); }, {}, false)},
    {"recent_samples_bucket_step_seconds", timeSeriesSecondsSetting},
    {"recent_samples_index_granularity", highRangeNonZeroSetting},
    {"recent_samples_index_granularity_bytes", indexGranularityBytesSetting},
    {"recent_samples_partition_by", timeSeriesPartitionBySetting},
    {"recent_samples_ttl_seconds", timeSeriesSecondsSetting},
    {"samples_bucket_step_seconds", timeSeriesSecondsSetting},
    {"samples_downsampling_periods",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             /// The short offsets need a small or zero `recent_samples_ttl_seconds`
             static const DB::Strings choices
                 = {"''",
                    "'1s:1s'",
                    "'1s:1m'",
                    "'10s:1s,1m:5s'",
                    "'1m:10s,1h:1m'",
                    "'5d:1m'",
                    "'5d:1m,30d:5m'",
                    "'5d:1s,10d:1m'",
                    "'30d:5m,180d:1h'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"samples_index_granularity", highRangeNonZeroSetting},
    {"samples_index_granularity_bytes", indexGranularityBytesSetting},
    {"samples_partition_by", timeSeriesPartitionBySetting},
    {"store_min_time_and_max_time", trueOrFalseSetting},
    {"store_time_ranges", trueOrFalseSetting},
    {"tags_bucket_step_seconds", timeSeriesSecondsSetting},
    {"tags_deduplication_cache_expiration_seconds", timeSeriesSecondsSetting},
    {"tags_deduplication_cache_size_bytes", bytesRangeSetting},
    {"tags_index_granularity", highRangeNonZeroSetting},
    {"tags_partition_by", timeSeriesPartitionBySetting},
    {"tags_to_columns",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings tags = {"job", "instance", "env", "host"};
             String res = "{";

             for (const auto & tag : tags)
             {
                 if (rg.nextBool())
                 {
                     res += fmt::format("{}'{}': '{}'", res.size() > 1 ? ", " : "", tag, rg.nextBool() ? tag : ("tag_" + tag));
                 }
             }
             return res + "}";
         },
         {},
         false)},
    {"version", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 16)); }, {}, false)}};

static std::unordered_map<String, CHSetting> mergeTreeColumnSettings
    = {{"min_compress_block_size", highRangeSetting}, {"max_compress_block_size", highRangeSetting}};

/// Mostly unlimited (0) or large, because a small limit makes `CREATE TABLE` in the database fail
static const auto maxTablesSetting = CHSetting(
    [](RandomGenerator & rg, FuzzConfig &)
    { return rg.nextMediumNumber() < 61 ? "0" : std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 1000)); },
    {},
    false);

std::unordered_map<String, CHSetting> allDatabaseSettings = {{"lazy_load_tables", trueOrFalseSetting}, {"max_tables", maxTablesSetting}};

/// The `default_replica_*` settings are skipped, because the engine arguments are always given, and
/// `collection_name` needs a named collection. `highRangeNonZero` stays far from the UInt64 lag overflow.
std::unordered_map<String, CHSetting> replicatedDatabaseSettings
    = {{"allow_skipping_old_temporary_tables_ddls_of_refreshable_materialized_views", trueOrFalseSetting},
       {"check_consistency", trueOrFalseSetting},
       {"internal_replication", trueOrFalseSetting},
       {"logs_to_keep", highRangeNonZeroSetting},
       {"max_broken_tables_ratio", probRangeSetting},
       {"max_replication_lag_to_enqueue", highRangeNonZeroSetting},
       {"max_retries_before_automatic_recovery",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 100)); },
            {"0", "1", "10"},
            false)},
       {"wait_entry_commited_timeout_sec",
        CHSetting(
            [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 3600)); },
            {"0", "1", "60", "3600"},
            false)}};

/// `DataLakeCatalog` settings besides the connection ones set by `createExternalDatabase`
std::unordered_map<String, CHSetting> dataLakeCatalogSettings = {
    {"flat_namespaces", trueOrFalseSetting},
    {"force_add_bucket", trueOrFalseSetting},
    {"oauth_server_use_request_body", trueOrFalseSetting},
    {"snapshot_loading_mode",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'auto'", "'all'", "'refs'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"storage_uri_style",
     CHSetting(
         [](RandomGenerator & rg, FuzzConfig &)
         {
             static const DB::Strings choices = {"'auto'", "'path'", "'virtual_hosted'"};
             return rg.pickRandomly(choices);
         },
         {},
         false)},
    {"use_unity_catalog_v2", trueOrFalseSetting}};

/// Inline disk paths must be inside `custom_local_disks_base_directory`, which is this one in CI and casa del dolor.
/// Cache and encrypted paths are relative, so they go under the cache base directory and the wrapped disk.
static const String inline_disks_base = "/var/lib/clickhouse/disks/";

/// A named disk a wrapper can go over: not `default` (outside the base directory), not wrapped the same way already,
/// and with metadata that supports MergeTree writes. A cache goes only over object storage, not over an encrypted disk
/// (which reports the type of the disk below it).
static const DiskInfo * pickWrappableDisk(RandomGenerator & rg, const FuzzConfig & fc, const bool for_encrypted)
{
    std::vector<const DiskInfo *> candidates;
    for (const auto & d : fc.disks)
    {
        if (d.name != "default"
            && (for_encrypted ? !d.is_encrypted : (!d.is_cached && !d.is_encrypted && d.type == "ObjectStorage"))
            && (d.type == "Local" || d.metadata_type == "Local" || d.metadata_type == "PlainRewritable"))
        {
            candidates.emplace_back(&d);
        }
    }
    return candidates.empty() ? nullptr : rg.pickRandomly(candidates);
}

/// An unnamed disk with storage: local, local blob storage, S3 on MinIO or Azure on Azurite. The metadata type is part
/// of the location, so one location keeps one layout, and a repeated definition reuses its disk. `plain` metadata is
/// left out: it makes the table read-only. `keeper` metadata exists only in Cloud builds, recognized by their named
/// Keeper disks, and it can't hold a database, whose metadata is committed with a move.
static String generateInlineLeafDisk(
    RandomGenerator & rg, const FuzzConfig & fc, const bool object_storage_only, const bool for_database = false)
{
    enum class LeafKind
    {
        Local,
        LocalBlob,
        ObjectStorageS3,
        S3,
        Azure
    };
    std::vector<LeafKind> kinds;
    if (!object_storage_only)
        kinds.emplace_back(LeafKind::Local);
    kinds.emplace_back(LeafKind::LocalBlob);
    if (fc.minio_server.has_value())
    {
        kinds.emplace_back(LeafKind::ObjectStorageS3);
        kinds.emplace_back(LeafKind::S3);
    }
    if (fc.azurite_server.has_value())
        kinds.emplace_back(LeafKind::Azure);
    const LeafKind kind = rg.pickRandomly(kinds);
    const uint32_t n = rg.randomInt<uint32_t>(0, 7);

    /// The Keeper prefix of `keeper` metadata is the key prefix of the objects, which an Azure disk from a connection
    /// string doesn't have, so it is only on S3
    DB::Strings metadata_types = {"local", "plain_rewritable"};
    if (kind == LeafKind::ObjectStorageS3 && !for_database && !fc.keeper_disks.empty())
        metadata_types.emplace_back("keeper");
    const uint32_t metadata_index = rg.randomInt<uint32_t>(0, static_cast<uint32_t>(metadata_types.size() - 1));
    const String & metadata_type = metadata_types[metadata_index];

    if (kind == LeafKind::Local)
    {
        return fmt::format("disk(type = local, path = '{}inline_local_{}/')", inline_disks_base, n);
    }
    if (kind == LeafKind::LocalBlob)
    {
        return fmt::format(
            "disk(type = object_storage, object_storage_type = local_blob_storage, metadata_type = {}, path = '{}inline_blob_{}_{}/')",
            metadata_type,
            inline_disks_base,
            metadata_type,
            n);
    }
    String options;
    if (kind != LeafKind::Azure && rg.nextSmallNumber() < 3)
    {
        /// Small parts make every write a multipart upload
        options += ", s3_max_single_part_upload_size = " + std::to_string(rg.nextBool() ? 0 : 1048576);
    }
    if (rg.nextSmallNumber() < 3)
    {
        options += ", skip_access_check = " + std::to_string(static_cast<uint32_t>(rg.nextBool()));
    }
    /// Only one `plain_rewritable` disk can be registered on a prefix, so the options are part of it
    const size_t options_hash = std::hash<String>{}(options) % 1000;
    if (kind == LeafKind::Azure)
    {
        /// A disk from a connection string has no key prefix, so each definition gets its own container, which is
        /// created when missing. Container names allow only lowercase letters, digits and hyphens.
        const ServerCredentials & sc = fc.azurite_server.value();
        return fmt::format(
            "disk(type = object_storage, object_storage_type = azure_blob_storage, metadata_type = {}, connection_string = '{}', "
            "container_name = 'inline-{}-{}-{}'{})",
            metadata_type,
            escapeSQLString(sc.database),
            metadata_index,
            n,
            options_hash,
            options);
    }
    const ServerCredentials & sc = fc.minio_server.value();
    return fmt::format(
        "{}, endpoint = 'http://{}:{}/{}/inline_disks/{}_{}_{}/', access_key_id = '{}', secret_access_key = '{}'{})",
        kind == LeafKind::ObjectStorageS3 ? fmt::format("disk(type = object_storage, object_storage_type = s3, metadata_type = {}", metadata_type)
                                  : String(n % 2 ? "disk(type = s3_plain_rewritable" : "disk(type = s3"),
        sc.server_hostname,
        sc.port,
        sc.database,
        kind == LeafKind::ObjectStorageS3 ? metadata_type : "s3",
        n,
        options_hash,
        escapeSQLString(sc.user),
        escapeSQLString(sc.secret),
        options);
}

/// `encrypted` over a named or another inline disk, or `cache` over a named or inline object storage disk (a cache is
/// rejected over anything else, `encrypted` included), up to `encrypted` over `cache` over a leaf
static String generateInlineDisk(RandomGenerator & rg, const FuzzConfig & fc, const uint32_t depth)
{
    const uint32_t next_option = rg.nextSmallNumber();
    if (depth > 1 || next_option < 4)
    {
        return generateInlineLeafDisk(rg, fc, false);
    }
    const bool encrypted = next_option < 7;
    const DiskInfo * named = rg.nextSmallNumber() < 4 ? pickWrappableDisk(rg, fc, encrypted) : nullptr;
    const String inner = named ? ("'" + named->name + "'")
                               : (encrypted ? generateInlineDisk(rg, fc, depth + 1) : generateInlineLeafDisk(rg, fc, true));
    String res = fmt::format("disk(type = {}, disk = {}", encrypted ? "encrypted" : "cache", inner);

    if (encrypted)
    {
        struct
        {
            const char * algo;
            size_t hex_len;
        } static constexpr algos[] = {{"AES_128_CTR", 32}, {"AES_192_CTR", 48}, {"AES_256_CTR", 64}};
        const auto & alg = algos[rg.randomInt<uint32_t>(0, 2)];
        String key;
        for (size_t i = 0; i < alg.hex_len / 16; i++)
            key += fmt::format("{:016x}", rg.randomInt<uint64_t>(0, std::numeric_limits<uint64_t>::max()));
        res += fmt::format(", algorithm = {}, key_hex = {}", alg.algo, key);
    }
    else
    {
        static constexpr uint64_t MiB = UINT64_C(1024) * UINT64_C(1024);
        /// `max_size_ratio_to_total_space` excludes `max_size`. It is kept small, since it is of the host disk, and the
        /// bounds below assume the smallest `max_size`, 1 MiB.
        uint64_t max_size = MiB;
        if (rg.nextSmallNumber() < 3)
            res += ", max_size_ratio_to_total_space = " + std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 0.0001, 0.01));
        else
        {
            max_size = rg.thresholdGenerator<uint64_t>(0.2, 0.2, MiB, MiB * UINT64_C(1024));
            res += ", max_size = '" + std::to_string(max_size) + "'";
        }
        if (rg.nextSmallNumber() < 4)
            res += ", cache_on_write_operations = " + std::to_string(static_cast<uint32_t>(rg.nextBool()));
        /// The default policy is SLRU, with a ratio of 0.6
        bool slru = true;
        bool overcommit = false;
        double slru_ratio = 0.6;
        if (rg.nextSmallNumber() < 4)
        {
            /// The overcommit variants exist only in builds with the distributed cache. They have the same queue layout,
            /// so `SLRU_OVERCOMMIT` has the same bounds as `SLRU`.
            static const DB::Strings policies = {"LRU", "SLRU", "LRU_OVERCOMMIT", "SLRU_OVERCOMMIT"};
            const String & policy = policies[rg.randomInt<uint32_t>(0, fc.has_distributed_cache ? 3 : 1)];
            slru = policy.starts_with("SLRU");
            overcommit = policy.ends_with("OVERCOMMIT");
            res += ", cache_policy = '" + policy + "'";
            if (slru && rg.nextBool())
            {
                const String ratio = std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 0.1, 0.9));
                res += ", slru_size_ratio = " + ratio;
                slru_ratio = std::stod(ratio);
            }
        }
        /// The split cache divides the queues again, and it is rejected with the overcommit policies
        double split_ratio = 1;
        if (!overcommit && rg.nextSmallNumber() < 3)
        {
            res += ", use_split_cache = 1";
            split_ratio = 0.1;
            if (rg.nextBool())
            {
                const String ratio = std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 0.1, 0.9));
                res += ", split_cache_ratio = " + ratio;
                split_ratio = std::stod(ratio);
            }
            split_ratio = std::min(split_ratio, 1 - split_ratio);
        }
        /// The cache splits `max_elements` by these ratios, each part must stay above zero
        if (rg.nextSmallNumber() < 4)
            res += ", max_elements = "
                + std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, split_ratio < 1 ? 1000 : 100, UINT64_C(1000000)));
        /// A file segment (32 MiB by default) must fit in each SLRU queue, and `boundary_alignment` (4 MiB by default)
        /// must not exceed it
        const uint64_t max_segment_size = slru
            ? static_cast<uint64_t>(static_cast<double>(max_size) * split_ratio * std::min(slru_ratio, 1 - slru_ratio)) - 1
            : MiB * UINT64_C(128);
        uint64_t segment_size = 32 * MiB;
        if (slru || rg.nextSmallNumber() < 4)
        {
            segment_size = rg.thresholdGenerator<uint64_t>(0.2, 0.2, UINT64_C(1024), max_segment_size);
            res += ", max_file_segment_size = " + std::to_string(segment_size);
            res += ", boundary_alignment = " + std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, UINT64_C(512), segment_size));
        }
        else if (rg.nextSmallNumber() < 4)
        {
            res += ", boundary_alignment = " + std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, UINT64_C(512), MiB));
        }
        if (rg.nextSmallNumber() < 4)
            res += ", load_metadata_asynchronously = " + std::to_string(static_cast<uint32_t>(rg.nextBool()));
        if (rg.nextSmallNumber() < 4)
            res += ", background_download_threads = " + std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 16));
        if (rg.nextSmallNumber() < 4)
            res += ", background_download_max_file_segment_size = "
                + std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, UINT64_C(1024), segment_size));
        if (rg.nextSmallNumber() < 4)
            res += ", background_download_queue_size_limit = " + std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 10000));
        if (rg.nextSmallNumber() < 4)
            res += ", allow_dynamic_cache_resize = " + std::to_string(static_cast<uint32_t>(rg.nextBool()));
        if (rg.nextSmallNumber() < 4)
            res += ", keep_free_space_size_ratio = " + std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 0.0, 1.0));
        if (rg.nextSmallNumber() < 4)
            res += ", keep_free_space_elements_ratio = " + std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 0.0, 1.0));
        if (rg.nextSmallNumber() < 3)
        {
            res += ", enable_bypass_cache_with_threshold = 1";
            if (rg.nextBool())
                res += ", bypass_cache_threshold = " + std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, MiB * UINT64_C(256)));
        }
        if (rg.nextSmallNumber() < 3)
            res += ", cache_hits_threshold = " + std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 10));
        if (rg.nextSmallNumber() < 3)
            res += ", skip_cache_on_disk_failure = " + std::to_string(static_cast<uint32_t>(rg.nextBool()));
        if (rg.nextSmallNumber() < 2)
            res += ", write_cache_per_user_id_directory = " + std::to_string(static_cast<uint32_t>(rg.nextBool()));
    }
    /// The path follows the rest of the definition, so another definition does not share the cache or the encrypted files
    return res + fmt::format(", path = '{}_{}/')", encrypted ? "encrypted" : "cache", std::hash<String>{}(res) % 100000);
}

void loadFuzzerTableSettings(const FuzzConfig & fc, const bool has_cloud_features)
{
    std::unordered_set<String> codecsEscpated;
    std::unordered_map<String, CHSetting> s3Settings;
    std::unordered_map<String, CHSetting> s3QueueTableSettings;
    std::unordered_map<String, CHSetting> azureBlobStorageSettings;
    std::unordered_map<String, CHSetting> azureQueueSettings;
    std::unordered_map<String, CHSetting> logTableSettings;

    for (const auto & codec : codecs)
    {
        codecsEscpated.insert("'" + codec + "'");
    }
    mergeTreeTableSettings.insert(
        {{"default_compression_codec",
          CHSetting([](RandomGenerator & rg, FuzzConfig &) { return "'" + generateNextCodecString(rg) + "'"; }, codecsEscpated, false)}});

    /// marks and primary key codecs are passed to CompressionCodecFactory::get() directly
    /// (no type context), so only block-compression codecs are valid — no transform codecs.
    static const DB::Strings blockCodecs = {"LZ4", "LZ4HC", "ZSTD", "ZXC", "AES_128_GCM_SIV", "AES_256_GCM_SIV", "NONE"};
    std::unordered_set<String> blockCodecsEscaped;
    for (const auto & codec : blockCodecs)
    {
        blockCodecsEscaped.insert("'" + codec + "'");
    }
    const auto & blockCompressSetting = CHSetting(
        [](RandomGenerator & rg, FuzzConfig &)
        {
            if (rg.nextSmallNumber() < 3)
            {
                /// Without a type, the alternatives that need one are skipped
                return "'" + formatFirstApplicable(rg) + "'";
            }
            const String & codec = rg.pickRandomly(blockCodecs);
            String res = codec;
            if (codec == "LZ4HC" && rg.nextBool())
                res += "(" + std::to_string(rg.randomInt<uint32_t>(0, 12)) + ")";
            else if (codec == "ZSTD" && rg.nextBool())
                res += "(" + std::to_string(rg.randomInt<uint32_t>(1, 22)) + ")";
            else if (codec == "ZXC" && rg.nextBool())
                res += "(" + std::to_string(rg.randomInt<uint32_t>(1, 7)) + ")";
            return "'" + res + "'";
        },
        blockCodecsEscaped,
        false);
    mergeTreeTableSettings.insert({{"marks_compression_codec", blockCompressSetting}});
    mergeTreeTableSettings.insert({{"primary_key_compression_codec", blockCompressSetting}});

    if (!fc.storage_policies.empty())
    {
        const auto & storage_policy_setting
            = CHSetting([&](RandomGenerator & rg, FuzzConfig &) { return "'" + rg.pickRandomly(fc.storage_policies) + "'"; }, {}, false);
        mergeTreeTableSettings.insert({{"storage_policy", storage_policy_setting}});
        logTableSettings.insert({{"storage_policy", storage_policy_setting}});
        restoreSettings.insert({{"storage_policy", storage_policy_setting}});
    }
    if (!fc.disks.empty())
    {
        const auto & disk_setting = CHSetting(
            [&](RandomGenerator & rg, FuzzConfig &) -> String
            {
                const auto & di = rg.pickRandomly(fc.disks);
                /// Inline local disk definition. A local disk can't share the path of another disk, and `default`'s path
                /// is outside the base directory, so each set of options gets its own directory there.
                if (di.type == "Local" && rg.nextSmallNumber() < 4)
                {
                    String res;
                    const uint32_t space_opt = rg.nextSmallNumber();
                    if (space_opt < 3)
                        res += ", keep_free_space_bytes = "
                            + std::to_string(
                                   rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, UINT64_C(1024) * UINT64_C(1024) * UINT64_C(1024)));
                    else if (space_opt < 5)
                        /// Of the total space: above the free fraction, every write fails with `NOT_ENOUGH_SPACE`
                        res += ", keep_free_space_ratio = " + std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 0.0, 0.1));
                    if (rg.nextBool())
                        res += ", thread_pool_size = " + std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 128));
                    return fmt::format(
                        "disk(type = local, path = '{}local_{}/'{})", inline_disks_base, std::hash<String>{}(res) % 100000, res);
                }
                /// Inline object_storage disk definition (only for Local object storage — no external credentials needed),
                /// under the metadata directory of a named disk with `Local` metadata. The path of other metadata types
                /// is not that directory, and a `plain_rewritable` prefix can't hold another one below it.
                if (di.type == "ObjectStorage" && di.object_storage_type == "Local" && di.metadata_type == "Local"
                    && rg.nextSmallNumber() < 4)
                {
                    /// The metadata keys are per type: an unknown one fails the `CREATE`. `plain` metadata and
                    /// `read_only` are left out, they make the table read-only.
                    String res;
                    const bool rewritable = rg.nextSmallNumber() < 4;
                    bool with_metadata_path = false;
                    if (rewritable)
                    {
                        res += ", metadata_type = plain_rewritable";
                        if (rg.nextSmallNumber() < 4)
                            res += ", enable_hard_links = " + std::to_string(static_cast<uint32_t>(rg.nextBool()));
                        if (rg.nextSmallNumber() < 4)
                            res += ", metadata_snapshot_enabled = " + std::to_string(static_cast<uint32_t>(rg.nextBool()));
                        if (rg.nextSmallNumber() < 4)
                            res += ", metadata_snapshot_write_delay_ms = "
                                + std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 10000));
                    }
                    else
                    {
                        if (rg.nextBool())
                            res += ", metadata_type = local";
                        with_metadata_path = rg.nextBool();
                        if (rg.nextBool())
                            res += ", metadata_keep_free_space_bytes = "
                                + std::to_string(
                                       rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, UINT64_C(1024) * UINT64_C(1024) * UINT64_C(1024)));
                        if (rg.nextSmallNumber() < 4)
                            res += ", persistent_removal_log = " + std::to_string(static_cast<uint32_t>(rg.nextBool()));
                        if (rg.nextSmallNumber() < 4)
                            res += ", metadata_removal_log_compaction_threshold = "
                                + std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 10000));
                    }
                    if (rg.nextSmallNumber() < 4)
                        res += ", enable_distributed_cache = " + std::to_string(static_cast<uint32_t>(rg.nextBool()));
                    if (rg.nextSmallNumber() < 4)
                        res += ", remove_shared_recursive_file_limit = "
                            + std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 1000));
                    if (rg.nextSmallNumber() < 4)
                        res += ", key_compatibility_prefix = 'compat_" + di.name + "/'";
                    if (rg.nextSmallNumber() < 4)
                        res += ", thread_pool_size = " + std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, 128));
                    /// Each set of options gets its own directory: only one `plain_rewritable` disk can be registered on a
                    /// prefix, a custom disk stays registered after its table is dropped, and two disks must not share
                    /// a metadata path
                    const String path = fmt::format(
                        "{}{}_{}/",
                        di.path,
                        rewritable ? "rewritable" : "blob",
                        std::hash<String>{}(res + (with_metadata_path ? "metadata" : "")) % 100000);
                    if (with_metadata_path)
                        res += ", metadata_path = '" + path + "metadata/'";
                    return "disk(type = object_storage, object_storage_type = local_blob_storage, path = '" + path + "'" + res + ")";
                }
                /// Inline `cache`/`encrypted` over a named or inline disk, or an inline leaf disk, also on S3
                if (rg.nextSmallNumber() < 5)
                    return generateInlineDisk(rg, fc, 0);
                return "'" + di.name + "'";
            },
            {},
            false);
        /// Data lake storage settings don't support inline `disk(...)` definitions, only disk names, because
        /// `DataLakeStorageSettings::loadFromQuery` applies the changes without converting the AST-backed
        /// field into a created disk like `MergeTreeSettings` does, giving `BAD_GET` exceptions. The `Log`
        /// family gives the same exception.
        const auto & disk_name_setting
            = CHSetting([&](RandomGenerator & rg, FuzzConfig &) { return "'" + rg.pickRandomly(fc.disks).name + "'"; }, {}, false);
        mergeTreeTableSettings.insert({{"disk", disk_setting}});
        logTableSettings.insert({{"disk", disk_name_setting}});
        dataLakeSettings.insert({{"disk", disk_name_setting}});
        paimonSettings.insert({{"disk", disk_name_setting}});

        /// A disk-backed database commits table metadata with an atomic rename, so its disk's metadata
        /// store must support `moveFile`: `Local` and `PlainRewritable` do, `Plain` (and read-only/keeper
        /// metadata) do not, which would make every `CREATE TABLE` in the database fail with NOT_IMPLEMENTED.
        DB::Strings database_safe_disks;
        for (const auto & di : fc.disks)
            if (di.metadata_type == "Local" || di.metadata_type == "PlainRewritable")
                database_safe_disks.emplace_back(di.name);
        /// Or an inline leaf disk, which keeps the same kinds of metadata
        const auto & database_disk_setting = CHSetting(
            [&fc, database_safe_disks](RandomGenerator & rg, FuzzConfig &) -> String
            {
                if (database_safe_disks.empty() || rg.nextSmallNumber() < 4)
                    return generateInlineLeafDisk(rg, fc, false, true);
                return "'" + rg.pickRandomly(database_safe_disks) + "'";
            },
            {},
            false);
        allDatabaseSettings.insert({{"disk", database_disk_setting}});

        /// `Set` and `Join` save their data with `replaceFile`, so they need the same disks. Names only,
        /// because both give `BAD_GET` exceptions on inline definitions.
        if (!database_safe_disks.empty())
        {
            const auto & set_join_disk_setting = CHSetting(
                [database_safe_disks](RandomGenerator & rg, FuzzConfig &) { return "'" + rg.pickRandomly(database_safe_disks) + "'"; },
                {},
                false);
            setTableSettings.insert({{"disk", set_join_disk_setting}});
            joinTableSettings.insert({{"disk", set_join_disk_setting}});
        }
    }
    if (fc.enable_fault_injection_settings)
    {
        mergeTreeTableSettings.insert(
            {{"fault_probability_after_part_commit", CHSetting(probRange, {}, false)},
             {"fault_probability_before_part_commit", CHSetting(probRange, {}, false)},
             {"min_free_disk_bytes_to_perform_insert", CHSetting(bytesRange, {}, false)},
             {"min_free_disk_ratio_to_perform_insert", CHSetting(probRange, {}, false)},
             /// A large value stops all background merges of the table
             {"min_unreserved_disk_space_for_merge", CHSetting(bytesRange, {}, false)}});
    }

    std::unordered_map<String, CHSetting> queueSettings
        = {{"after_processing",
            CHSetting(
                [](RandomGenerator & rg, FuzzConfig &)
                {
                    static const DB::Strings choices = {"'keep'", "'delete'", "'move'", "'tag'"};
                    return rg.pickRandomly(choices);
                },
                {"'keep'", "'delete'", "'move'", "'tag'"},
                false)},
           {"after_processing_move_prefix", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return fmt::format("'moved{}/'", rg.randomInt<uint32_t>(0, 3)); }, {}, false)},
           {"after_processing_move_preserve_path", trueOrFalseSetting},
           {"after_processing_retries", highRangeSetting},
           {"after_processing_tag_key", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return String(rg.nextBool() ? "'processed'" : "'fuzz'"); }, {}, false)},
           {"after_processing_tag_value", CHSetting([](RandomGenerator & rg, FuzzConfig &) { return String(rg.nextBool() ? "'1'" : "'fuzz'"); }, {}, false)},
           {"bucketing_mode",
            CHSetting(
                [](RandomGenerator & rg, FuzzConfig &)
                {
                    static const DB::Strings choices = {"'path'", "'partition'"};
                    return rg.pickRandomly(choices);
                },
                {"'path'", "'partition'"},
                false)},
           {"buckets",
            CHSetting(
                [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 3000)); },
                {"0", "1", "2", "8", "10", "100", "1000"},
                false)},
           {"commit_on_select", trueOrFalseSettingNoOracle},
           {"deduplication_v2", trueOrFalseSettingNoOracle},
           {"enable_hash_ring_filtering", trueOrFalseSetting},
           {"enable_logging_to_queue_log", trueOrFalseSetting},
           {"list_objects_batch_size",
            CHSetting(
                [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, 3000)); },
                {"0", "1", "2", "8", "10", "100", "1000"},
                false)},
           {"loading_retries", highRangeSetting},
           {"max_processed_bytes_before_commit", CHSetting(bytesRange, {}, false)},
           {"max_processed_files_before_commit", CHSetting(rowsRange, {}, false)},
           {"max_processed_rows_before_commit", CHSetting(rowsRange, {}, false)},
           {"max_processing_time_sec_before_commit", highRangeSetting},
           {"metadata_cache_size_bytes", CHSetting(bytesRange, {}, false)},
           {"metadata_cache_size_elements", CHSetting(rowsRange, {}, false)},
           {"min_insert_block_size_bytes_for_materialized_views", CHSetting(bytesRange, {}, false)},
           {"min_insert_block_size_rows_for_materialized_views", CHSetting(rowsRange, {}, false)},
           {"parallel_inserts", trueOrFalseSetting},
           /// `partitioning_mode = 'regex'` needs both, the component naming one capture group of the regex
           {"partition_component",
            CHSetting(
                [](RandomGenerator & rg, FuzzConfig &)
                {
                    static const DB::Strings choices = {"'p'", "'a'", "'b'", "'missing'", "''"};
                    return rg.pickRandomly(choices);
                },
                {},
                false)},
           {"partition_regex",
            CHSetting(
                [](RandomGenerator & rg, FuzzConfig &)
                {
                    static const DB::Strings choices
                        = {"'(?P<p>[^_.]+).*'",
                           "'(?P<p>[0-9]+).*'",
                           "'(?P<p>.+)'",
                           "'(?P<a>[^_]+)_(?P<b>.*)'",
                           "'(?P<p>[a-z]+)(?P<a>[0-9]*)'",
                           "'no_groups'",
                           "'(?P<p>'"};
                    return rg.pickRandomly(choices);
                },
                {},
                false)},
           {"partitioning_mode",
            CHSetting(
                [](RandomGenerator & rg, FuzzConfig &)
                {
                    static const DB::Strings choices = {"'none'", "'hive'", "'regex'"};
                    return rg.pickRandomly(choices);
                },
                {"'none'", "'hive'", "'regex'"},
                false)},
           {"persistent_processing_node_ttl_seconds", highRangeSetting},
           {"polling_backoff_ms", CHSetting(highRange, {}, false)},
           {"polling_max_timeout_ms", CHSetting(highRange, {}, false)},
           {"polling_min_timeout_ms", CHSetting(highRange, {}, false)},
           {"processing_state_cache_ttl_seconds", CHSetting(highRange, {}, false)},
           {"processing_threads_num", threadSetting},
           {"tracked_file_ttl_sec", highRangeSetting},
           {"tracked_files_limit", CHSetting(rowsRange, {}, false)},
           {"use_hive_partitioning", trueOrFalseSetting},
           {"use_persistent_processing_nodes", trueOrFalseSettingNoOracle}};
    s3QueueTableSettings.insert(s3Settings.begin(), s3Settings.end());
    s3QueueTableSettings.insert(queueSettings.begin(), queueSettings.end());
    /// s3queue_ settings are exclusive to S3Queue
    s3QueueTableSettings.insert(
        {{"s3queue_buckets", bucketsRangeSetting},
         {"s3queue_enable_logging_to_s3queue_log", trueOrFalseSetting},
         {"s3queue_processing_threads_num", threadSetting},
         {"s3queue_tracked_files_limit", CHSetting(rowsRange, {}, false)}});
    azureQueueSettings.insert(azureBlobStorageSettings.begin(), azureBlobStorageSettings.end());
    azureQueueSettings.insert(queueSettings.begin(), queueSettings.end());

    DB::Strings merge_selector_choices = {"'Simple'", "'StochasticSimple'", "'Manual'"};
    if (!has_cloud_features)
    {
        /// With cloud features a MergeTree may become a SharedMergeTree, whose coordinated merges
        /// request several merges at once, which `Trivial` rejects with a LOGICAL_ERROR by design
        merge_selector_choices.emplace_back("'Trivial'");
    }
    mergeTreeTableSettings.insert(
        {{"merge_selector_algorithm",
          CHSetting(
              [merge_selector_choices](RandomGenerator & rg, FuzzConfig &) { return rg.pickRandomly(merge_selector_choices); },
              {merge_selector_choices.begin(), merge_selector_choices.end()},
              false)}});

    if (!fc.timezones.empty())
    {
        /// The time zone of the `DateTime64` that Iceberg `timestamptz` columns are mapped to, also settable per `DataLakeCatalog` database
        const auto timestamptz_zone = CHSetting(
            [](RandomGenerator & rg, FuzzConfig & cfg) { return "'" + (rg.nextBool() ? String("UTC") : rg.pickRandomly(cfg.timezones)) + "'"; },
            {},
            false);
        icebergTableOnlySettings.insert({{"iceberg_timezone_for_timestamptz", timestamptz_zone}});
        dataLakeCatalogSettings.insert({{"iceberg_timezone_for_timestamptz", timestamptz_zone}});
    }
    for (const auto & entry : fc.disallowed_settings)
    {
        mergeTreeTableSettings.erase(entry);
        restoreSettings.erase(entry);
        backupSettings.erase(entry);
        flatLayoutSettings.erase(entry);
        hashedLayoutSettings.erase(entry);
        hashedArrayLayoutSettings.erase(entry);
        rangeHashedLayoutSettings.erase(entry);
        polygonIndexLayoutSettings.erase(entry);
        cachedLayoutSettings.erase(entry);
        dataLakeSettings.erase(entry);
        icebergTableOnlySettings.erase(entry);
        paimonSettings.erase(entry);
        fileTableSettings.erase(entry);
        distributedTableSettings.erase(entry);
        memoryTableSettings.erase(entry);
        setTableSettings.erase(entry);
        joinTableSettings.erase(entry);
        embeddedRocksDBTableSettings.erase(entry);
        kafkaTableSettings.erase(entry);
        natsTableSettings.erase(entry);
        rabbitMQTableSettings.erase(entry);
        mySQLTableSettings.erase(entry);
        mergeTreeColumnSettings.erase(entry);
        s3Settings.erase(entry);
        s3QueueTableSettings.erase(entry);
        azureBlobStorageSettings.erase(entry);
        azureQueueSettings.erase(entry);
        logTableSettings.erase(entry);
        replicatedDatabaseSettings.erase(entry);
        allDatabaseSettings.erase(entry);
    }
    if (fc.remote_servers.size() < 2)
    {
        /// On a single server a table rarely has another replica that merges, so `always_fetch_merged_part` only stops its merges
        mergeTreeTableSettings.erase("always_fetch_merged_part");
    }
    /// The MergeTree settings `ProjectionDescription::getProjectionFromAST` accepts in `WITH SETTINGS`, for both forms
    static const std::vector<String> projection_setting_names
        = {"add_minmax_index_for_block_number_column",
           "add_minmax_index_for_block_offset_column",
           "add_minmax_index_for_numeric_columns",
           "add_minmax_index_for_string_columns",
           "add_minmax_index_for_temporal_columns",
           "index_granularity",
           "index_granularity_bytes",
           "map_serialization_version",
           "map_serialization_version_for_zero_level_parts",
           "max_compress_block_size",
           "min_bytes_for_wide_part",
           "min_compress_block_size",
           "min_level_for_wide_part",
           "min_rows_for_wide_part",
           "nullable_serialization_version",
           "propagate_types_serialization_versions_to_nested_types",
           "ratio_of_defaults_for_sparse_serialization",
           "replace_long_file_name_to_hash",
           "serialization_info_version",
           "string_serialization_version",
           "write_marks_for_substreams_in_compact_parts"};
    for (const auto & name : projection_setting_names)
    {
        if (const auto it = mergeTreeTableSettings.find(name); it != mergeTreeTableSettings.end())
            projectionSettings.insert(*it);
    }
    auto icebergTableSettings = dataLakeSettings;
    icebergTableSettings.insert(icebergTableOnlySettings.begin(), icebergTableOnlySettings.end());

    /// Local lake engines get absolute dolor-managed paths; with a `disk` setting the server
    /// resolves the path against that disk and rejects absolute paths (BAD_ARGUMENTS)
    auto dataLakeLocalSettings = dataLakeSettings;
    auto icebergLocalTableSettings = icebergTableSettings;
    auto paimonLocalSettings = paimonSettings;
    dataLakeLocalSettings.erase("disk");
    icebergLocalTableSettings.erase("disk");
    paimonLocalSettings.erase("disk");

    allTableSettings.insert(
        {{MergeTree, mergeTreeTableSettings},
         {ReplacingMergeTree, mergeTreeTableSettings},
         {CoalescingMergeTree, mergeTreeTableSettings},
         {SummingMergeTree, mergeTreeTableSettings},
         {AggregatingMergeTree, mergeTreeTableSettings},
         {CollapsingMergeTree, mergeTreeTableSettings},
         {VersionedCollapsingMergeTree, mergeTreeTableSettings},
         {GraphiteMergeTree, mergeTreeTableSettings},
         {File, fileTableSettings},
         {Null, {}},
         {Set, setTableSettings},
         {Join, joinTableSettings},
         {Memory, memoryTableSettings},
         {StripeLog, logTableSettings},
         {Log, logTableSettings},
         {TinyLog, logTableSettings},
         {EmbeddedRocksDB, embeddedRocksDBTableSettings},
         {Buffer, {}},
         {MySQL, mySQLTableSettings},
         {PostgreSQL, {}},
         {SQLite, {}},
         {MongoDB, {}},
         {Redis, {}},
         {S3, s3Settings},
         {S3Queue, s3QueueTableSettings},
         {Hudi, {}},
         {DeltaLakeS3, dataLakeSettings},
         {DeltaLakeAzure, dataLakeSettings},
         {DeltaLakeLocal, dataLakeLocalSettings},
         {IcebergS3, icebergTableSettings},
         {IcebergAzure, icebergTableSettings},
         {IcebergLocal, icebergLocalTableSettings},
         {PaimonS3, paimonSettings},
         {PaimonAzure, paimonSettings},
         {PaimonLocal, paimonLocalSettings},
         {Merge, {}},
         {Distributed, distributedTableSettings},
         {Remote, distributedTableSettings},
         {RemoteSecure, distributedTableSettings},
         {Dictionary, {}},
         {GenerateRandom, {}},
         {AzureBlobStorage, azureBlobStorageSettings},
         {AzureQueue, azureQueueSettings},
         {URL, {}},
         {KeeperMap, {}},
         {ExternalDistributed, {}},
         {MaterializedPostgreSQL, materializedPostgreSQLTableSettings},
         {ArrowFlight, {}},
         {Alias, {}},
         {TimeSeries, timeSeriesTableSettings},
         {HDFS, {}},
         {Hive, hiveTableSettings},
         {JDBC, {}},
         {Kafka, kafkaTableSettings},
         {NATS, natsTableSettings},
         {ODBC, {}},
         {RabbitMQ, rabbitMQTableSettings},
         {YTsaurus, ytsaurusTableSettings},
         {Executable, executableTableSettings},
         {ExecutablePool, executableTableSettings},
         {FileLog, fileLogTableSettings}});

    /// These change the rows a read returns: a metadata pin keeps an old snapshot or none (a UUID no metadata file has),
    /// incremental reads return only new data, and Memory limits drop the oldest blocks on insert
    oracleTableSettings.insert(allTableSettings.begin(), allTableSettings.end());
    for (auto & [_, settings] : oracleTableSettings)
    {
        for (const auto & name :
             {"iceberg_metadata_file_path",
              "iceberg_metadata_table_uuid",
              "paimon_incremental_read",
              "max_rows_to_keep",
              "max_bytes_to_keep"})
        {
            settings.erase(name);
        }
    }

    allColumnSettings.insert(
        {{MergeTree, mergeTreeColumnSettings},
         {ReplacingMergeTree, mergeTreeColumnSettings},
         {CoalescingMergeTree, mergeTreeColumnSettings},
         {SummingMergeTree, mergeTreeColumnSettings},
         {AggregatingMergeTree, mergeTreeColumnSettings},
         {CollapsingMergeTree, mergeTreeColumnSettings},
         {VersionedCollapsingMergeTree, mergeTreeColumnSettings},
         {GraphiteMergeTree, mergeTreeColumnSettings},
         {File, {}},
         {Null, {}},
         {Set, {}},
         {Join, {}},
         {Memory, {}},
         {StripeLog, {}},
         {Log, {}},
         {TinyLog, {}},
         {EmbeddedRocksDB, {}},
         {Buffer, {}},
         {MySQL, {}},
         {PostgreSQL, {}},
         {SQLite, {}},
         {MongoDB, {}},
         {Redis, {}},
         {S3, {}},
         {S3Queue, {}},
         {Hudi, {}},
         {DeltaLakeS3, {}},
         {DeltaLakeAzure, {}},
         {DeltaLakeLocal, {}},
         {IcebergS3, {}},
         {IcebergAzure, {}},
         {IcebergLocal, {}},
         {PaimonS3, {}},
         {PaimonAzure, {}},
         {PaimonLocal, {}},
         {Merge, {}},
         {Distributed, {}},
         {Remote, {}},
         {RemoteSecure, {}},
         {Dictionary, {}},
         {GenerateRandom, {}},
         {AzureBlobStorage, {}},
         {AzureQueue, {}},
         {URL, {}},
         {KeeperMap, {}},
         {ExternalDistributed, {}},
         {MaterializedPostgreSQL, {}},
         {ArrowFlight, {}},
         {Alias, {}},
         {TimeSeries, {}},
         {HDFS, {}},
         {Hive, {}},
         {JDBC, {}},
         {Kafka, {}},
         {NATS, {}},
         {ODBC, {}},
         {RabbitMQ, {}},
         {YTsaurus, {}},
         {Executable, {}},
         {ExecutablePool, {}},
         {FileLog, {}}});

    allDictionaryLayoutSettings.insert(
        {{CACHE, cachedLayoutSettings},
         {COMPLEX_KEY_CACHE, cachedLayoutSettings},
         {COMPLEX_KEY_DIRECT, {}},
         {COMPLEX_KEY_HASHED, hashedLayoutSettings},
         {COMPLEX_KEY_HASHED_ARRAY, hashedArrayLayoutSettings},
         {COMPLEX_KEY_RANGE_HASHED, rangeHashedLayoutSettings},
         {COMPLEX_KEY_SPARSE_HASHED, hashedLayoutSettings},
         {COMPLEX_KEY_SSD_CACHE, cachedLayoutSettings},
         {DIRECT, {}},
         {FLAT, flatLayoutSettings},
         {HASHED, hashedLayoutSettings},
         {HASHED_ARRAY, hashedArrayLayoutSettings},
         {IP_TRIE, ipTreeLayoutSettings},
         {RANGE_HASHED, rangeHashedLayoutSettings},
         {REGEXP_TREE, {}},
         {SPARSE_HASHED, hashedLayoutSettings},
         {SSD_CACHE, cachedLayoutSettings},
         {POLYGON, polygonIndexLayoutSettings},
         {POLYGON_SIMPLE, {}},
         {POLYGON_INDEX_EACH, polygonIndexLayoutSettings},
         {POLYGON_INDEX_CELL, polygonIndexLayoutSettings}});

    for (const auto & entry : fc.hot_table_settings)
    {
        if (!mergeTreeTableSettings.contains(entry))
        {
            throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Unknown MergeTree table setting: {}", entry);
        }
    }
}

}
