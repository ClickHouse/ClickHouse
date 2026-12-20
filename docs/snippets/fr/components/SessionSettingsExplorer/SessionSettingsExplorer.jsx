const SessionSettingsExplorer = ({ href: baseRoute }) => {
  // Le moteur de rendu de production de Mintlify évalue le composant exporté sans
  // conserver les liaisons de portée du module. L'initialisation paresseuse de l'état conserve les données générées dans
  // cette portée d'évaluation, tout en ne les construisant qu'une seule fois par montage.
  const [entries] = useState(() => [
    {
      label: "additional_*",
      count: 2,
      settings: [
        { name: "additional_result_filter", path: "/additional#additional_result_filter", default: '""' },
        { name: "additional_table_filters", path: "/additional#additional_table_filters", default: "{}" }
      ],
      children: []
    },
    {
      label: "aggregate_*",
      count: 2,
      settings: [
        { name: "aggregate_function_input_format", path: "/aggregate#aggregate_function_input_format", default: "state" },
        { name: "aggregate_functions_null_for_empty", path: "/aggregate#aggregate_functions_null_for_empty", default: "0" }
      ],
      children: []
    },
    {
      label: "aggregation_*",
      count: 2,
      settings: [
        { name: "aggregation_in_order_max_block_bytes", path: "/aggregation#aggregation_in_order_max_block_bytes", default: "50000000" },
        { name: "aggregation_memory_efficient_merge_threads", path: "/aggregation#aggregation_memory_efficient_merge_threads", default: "0" }
      ],
      children: []
    },
    {
      label: "ai_function_*",
      count: 12,
      settings: [
        { name: "ai_function_embedding_default_credentials", path: "/ai-function#ai_function_embedding_default_credentials", default: '""' },
        { name: "ai_function_embedding_max_batch_size", path: "/ai-function#ai_function_embedding_max_batch_size", default: "100" },
        { name: "ai_function_max_api_calls_per_query", path: "/ai-function#ai_function_max_api_calls_per_query", default: "0" },
        { name: "ai_function_max_concurrent_requests_per_thread", path: "/ai-function#ai_function_max_concurrent_requests_per_thread", default: "8" },
        { name: "ai_function_max_input_tokens_per_query", path: "/ai-function#ai_function_max_input_tokens_per_query", default: "0" },
        { name: "ai_function_max_output_tokens_per_query", path: "/ai-function#ai_function_max_output_tokens_per_query", default: "0" },
        { name: "ai_function_max_retries", path: "/ai-function#ai_function_max_retries", default: "3" },
        { name: "ai_function_request_timeout_sec", path: "/ai-function#ai_function_request_timeout_sec", default: "60" },
        { name: "ai_function_retry_initial_delay_ms", path: "/ai-function#ai_function_retry_initial_delay_ms", default: "1000" },
        { name: "ai_function_text_default_credentials", path: "/ai-function#ai_function_text_default_credentials", default: '""' },
        { name: "ai_function_throw_on_error", path: "/ai-function#ai_function_throw_on_error", default: "1" },
        { name: "ai_function_throw_on_quota_exceeded", path: "/ai-function#ai_function_throw_on_quota_exceeded", default: "1" }
      ],
      children: []
    },
    {
      label: "allow_*",
      count: 55,
      settings: [
        { name: "allow_aggregate_partitions_independently", path: "/allow#allow_aggregate_partitions_independently", default: "1" },
        { name: "allow_ai_functions", path: "/allow#allow_ai_functions", default: "1" },
        { name: "allow_archive_path_syntax", path: "/allow#allow_archive_path_syntax", default: "1" },
        { name: "allow_asynchronous_read_from_io_pool_for_merge_tree", path: "/allow#allow_asynchronous_read_from_io_pool_for_merge_tree", default: "0" },
        { name: "allow_block_nested_loop_join", path: "/allow#allow_block_nested_loop_join", default: "1" },
        { name: "allow_calculating_subcolumns_sizes_for_merge_tree_reading", path: "/allow#allow_calculating_subcolumns_sizes_for_merge_tree_reading", default: "1" },
        { name: "allow_changing_replica_until_first_data_packet", path: "/allow#allow_changing_replica_until_first_data_packet", default: "0" },
        { name: "allow_correlated_subqueries", path: "/allow#allow_correlated_subqueries", default: "1" },
        { name: "allow_create_index_without_type", path: "/allow#allow_create_index_without_type", default: "0" },
        { name: "allow_creating_set_partitions_independently", path: "/allow#allow_creating_set_partitions_independently", default: "1" },
        { name: "allow_custom_error_code_in_throwif", path: "/allow#allow_custom_error_code_in_throwif", default: "0" },
        { name: "allow_database_glue_catalog", path: "/allow#allow_database_glue_catalog", default: "1" },
        { name: "allow_database_iceberg", path: "/allow#allow_database_iceberg", default: "1" },
        { name: "allow_database_unity_catalog", path: "/allow#allow_database_unity_catalog", default: "1" },
        { name: "allow_ddl", path: "/allow#allow_ddl", default: "1" },
        { name: "allow_delta_lake_create_table", path: "/allow#allow_delta_lake_create_table", default: "0" },
        { name: "allow_delta_lake_writes", path: "/allow#allow_delta_lake_writes", default: "0" },
        { name: "allow_distinct_partitions_independently", path: "/allow#allow_distinct_partitions_independently", default: "1" },
        { name: "allow_distributed_ddl", path: "/allow#allow_distributed_ddl", default: "1" },
        { name: "allow_drop_detached", path: "/allow#allow_drop_detached", default: "0" },
        { name: "allow_dynamic_type_in_join_keys", path: "/allow#allow_dynamic_type_in_join_keys", default: "0" },
        { name: "allow_executable_tables", path: "/allow#allow_executable_tables", default: "1" },
        { name: "allow_execute_multiif_columnar", path: "/allow#allow_execute_multiif_columnar", default: "1" },
        { name: "allow_expire_snapshots", path: "/allow#allow_expire_snapshots", default: "0" },
        { name: "allow_fuzz_query_functions", path: "/allow#allow_fuzz_query_functions", default: "0" },
        { name: "allow_general_join_planning", path: "/allow#allow_general_join_planning", default: "1" },
        { name: "allow_geo_types_in_iceberg", path: "/allow#allow_geo_types_in_iceberg", default: "0" },
        { name: "allow_get_client_http_header", path: "/allow#allow_get_client_http_header", default: "0" },
        { name: "allow_hyperscan", path: "/allow#allow_hyperscan", default: "1" },
        { name: "allow_iceberg_remove_orphan_files", path: "/allow#allow_iceberg_remove_orphan_files", default: "0" },
        { name: "allow_insert_into_iceberg", path: "/allow#allow_insert_into_iceberg", default: "0" },
        { name: "allow_introspection_functions", path: "/allow#allow_introspection_functions", default: "0" },
        { name: "allow_join_right_table_sorting", path: "/allow#allow_join_right_table_sorting", default: "0" },
        { name: "allow_kafka_offsets_storage_in_keeper", path: "/allow#allow_kafka_offsets_storage_in_keeper", default: "0" },
        { name: "allow_key_condition_coalesce_rewrite", path: "/allow#allow_key_condition_coalesce_rewrite", default: "1" },
        { name: "allow_limit_by_partitions_independently", path: "/allow#allow_limit_by_partitions_independently", default: "1" },
        { name: "allow_lossy_numeric_supertype", path: "/allow#allow_lossy_numeric_supertype", default: "0" },
        { name: "allow_materialized_view_with_bad_select", path: "/allow#allow_materialized_view_with_bad_select", default: "0" },
        { name: "allow_metadata_only_named_tuple_alter", path: "/allow#allow_metadata_only_named_tuple_alter", default: "0" },
        { name: "allow_minmax_index_for_json", path: "/allow#allow_minmax_index_for_json", default: "0" },
        { name: "allow_non_metadata_alters", path: "/allow#allow_non_metadata_alters", default: "1" },
        { name: "allow_nonconst_timezone_arguments", path: "/allow#allow_nonconst_timezone_arguments", default: "0" },
        { name: "allow_nullable_tuple_in_extracted_subcolumns", path: "/allow#allow_nullable_tuple_in_extracted_subcolumns", default: "1" },
        { name: "allow_parallel_distinct", path: "/allow#allow_parallel_distinct", default: "1" },
        { name: "allow_preliminary_distinct_abandoning", path: "/allow#allow_preliminary_distinct_abandoning", default: "1" },
        { name: "allow_rank_dense_rank_arguments", path: "/allow#allow_rank_dense_rank_arguments", default: "0" },
        { name: "allow_reorder_prewhere_conditions", path: "/allow#allow_reorder_prewhere_conditions", default: "1" },
        { name: "allow_replace_partition_from_empty_source", path: "/allow#allow_replace_partition_from_empty_source", default: "0" },
        { name: "allow_reserved_column_names", path: "/allow#allow_reserved_column_names", default: "0" },
        { name: "allow_settings_after_format_in_insert", path: "/allow#allow_settings_after_format_in_insert", default: "0" },
        { name: "allow_simdjson", path: "/allow#allow_simdjson", default: "1" },
        { name: "allow_special_serialization_kinds_in_output_formats", path: "/allow#allow_special_serialization_kinds_in_output_formats", default: "1" },
        { name: "allow_unrestricted_reads_from_keeper", path: "/allow#allow_unrestricted_reads_from_keeper", default: "0" },
        { name: "allow_url_wildcard_from_index_pages", path: "/allow#allow_url_wildcard_from_index_pages", default: "0" },
        { name: "allow_window_partitions_independently", path: "/allow#allow_window_partitions_independently", default: "1" }
      ],
      children: []
    },
    {
      label: "allow_deprecated_*",
      count: 3,
      settings: [
        { name: "allow_deprecated_database_ordinary", path: "/allow-deprecated#allow_deprecated_database_ordinary", default: "0" },
        { name: "allow_deprecated_error_prone_window_functions", path: "/allow-deprecated#allow_deprecated_error_prone_window_functions", default: "0" },
        { name: "allow_deprecated_syntax_for_merge_tree", path: "/allow-deprecated#allow_deprecated_syntax_for_merge_tree", default: "0" }
      ],
      children: []
    },
    {
      label: "allow_experimental_*",
      count: 8,
      settings: [
        { name: "allow_experimental_analyzer", path: "/allow-experimental#allow_experimental_analyzer", default: "1" },
        { name: "allow_experimental_codecs_in_received_data", path: "/allow-experimental#allow_experimental_codecs_in_received_data", default: "0" },
        { name: "allow_experimental_gpu_aggregation", path: "/allow-experimental#allow_experimental_gpu_aggregation", default: "0" },
        { name: "allow_experimental_hash_functions", path: "/allow-experimental#allow_experimental_hash_functions", default: "0" },
        { name: "allow_experimental_iceberg_compaction", path: "/allow-experimental#allow_experimental_iceberg_compaction", default: "0" },
        { name: "allow_experimental_nlp_functions", path: "/allow-experimental#allow_experimental_nlp_functions", default: "0" },
        { name: "allow_experimental_parallel_reading_from_replicas", path: "/allow-experimental#allow_experimental_parallel_reading_from_replicas", default: "0" },
        { name: "allow_experimental_shuffle_query", path: "/allow-experimental#allow_experimental_shuffle_query", default: "0" }
      ],
      children: []
    },
    {
      label: "allow_nondeterministic_*",
      count: 2,
      settings: [
        { name: "allow_nondeterministic_mutations", path: "/allow-nondeterministic#allow_nondeterministic_mutations", default: "0" },
        { name: "allow_nondeterministic_optimize_skip_unused_shards", path: "/allow-nondeterministic#allow_nondeterministic_optimize_skip_unused_shards", default: "0" }
      ],
      children: []
    },
    {
      label: "allow_prefetched_*",
      count: 2,
      settings: [
        { name: "allow_prefetched_read_pool_for_local_filesystem", path: "/allow-prefetched#allow_prefetched_read_pool_for_local_filesystem", default: "0" },
        { name: "allow_prefetched_read_pool_for_remote_filesystem", path: "/allow-prefetched#allow_prefetched_read_pool_for_remote_filesystem", default: "1" }
      ],
      children: []
    },
    {
      label: "allow_push_*",
      count: 2,
      settings: [
        { name: "allow_push_predicate_ast_for_distributed_subqueries", path: "/allow-push#allow_push_predicate_ast_for_distributed_subqueries", default: "1" },
        { name: "allow_push_predicate_when_subquery_contains_with", path: "/allow-push#allow_push_predicate_when_subquery_contains_with", default: "1" }
      ],
      children: []
    },
    {
      label: "allow_statistics_*",
      count: 2,
      settings: [
        { name: "allow_statistics", path: "/allow-statistics#allow_statistics", default: "1" },
        { name: "allow_statistics_optimize", path: "/allow-statistics#allow_statistics_optimize", default: "1" }
      ],
      children: []
    },
    {
      label: "allow_suspicious_*",
      count: 10,
      settings: [
        { name: "allow_suspicious_aggregate_function_version_0", path: "/allow-suspicious#allow_suspicious_aggregate_function_version_0", default: "0" },
        { name: "allow_suspicious_codecs", path: "/allow-suspicious#allow_suspicious_codecs", default: "0" },
        { name: "allow_suspicious_fixed_string_types", path: "/allow-suspicious#allow_suspicious_fixed_string_types", default: "0" },
        { name: "allow_suspicious_indexes", path: "/allow-suspicious#allow_suspicious_indexes", default: "0" },
        { name: "allow_suspicious_low_cardinality_types", path: "/allow-suspicious#allow_suspicious_low_cardinality_types", default: "0" },
        { name: "allow_suspicious_primary_key", path: "/allow-suspicious#allow_suspicious_primary_key", default: "0" },
        { name: "allow_suspicious_ttl_expressions", path: "/allow-suspicious#allow_suspicious_ttl_expressions", default: "0" },
        { name: "allow_suspicious_types_in_group_by", path: "/allow-suspicious#allow_suspicious_types_in_group_by", default: "0" },
        { name: "allow_suspicious_types_in_order_by", path: "/allow-suspicious#allow_suspicious_types_in_order_by", default: "0" },
        { name: "allow_suspicious_variant_types", path: "/allow-suspicious#allow_suspicious_variant_types", default: "0" }
      ],
      children: []
    },
    {
      label: "alter_*",
      count: 4,
      settings: [
        { name: "alter_move_to_space_execute_async", path: "/alter#alter_move_to_space_execute_async", default: "0" },
        { name: "alter_partition_verbose_result", path: "/alter#alter_partition_verbose_result", default: "0" },
        { name: "alter_sync", path: "/alter#alter_sync", default: "1" },
        { name: "alter_update_mode", path: "/alter#alter_update_mode", default: "heavy" }
      ],
      children: []
    },
    {
      label: "analyzer_compatibility_*",
      count: 7,
      settings: [
        {
          name: "analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested",
          path: "/analyzer-compatibility#analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested",
          default: "1"
        },
        { name: "analyzer_compatibility_allow_cte_redefinition", path: "/analyzer-compatibility#analyzer_compatibility_allow_cte_redefinition", default: "0" },
        { name: "analyzer_compatibility_allow_non_aggregate_in_having", path: "/analyzer-compatibility#analyzer_compatibility_allow_non_aggregate_in_having", default: "0" },
        { name: "analyzer_compatibility_apply_final_to_all_joined_tables", path: "/analyzer-compatibility#analyzer_compatibility_apply_final_to_all_joined_tables", default: "0" },
        { name: "analyzer_compatibility_join_using_top_level_identifier", path: "/analyzer-compatibility#analyzer_compatibility_join_using_top_level_identifier", default: "0" },
        { name: "analyzer_compatibility_multiple_joins_qualify_column_names", path: "/analyzer-compatibility#analyzer_compatibility_multiple_joins_qualify_column_names", default: "0" },
        { name: "analyzer_compatibility_prefer_alias_over_subcolumn", path: "/analyzer-compatibility#analyzer_compatibility_prefer_alias_over_subcolumn", default: "0" }
      ],
      children: []
    },
    {
      label: "apply_*",
      count: 6,
      settings: [
        { name: "apply_deleted_mask", path: "/apply#apply_deleted_mask", default: "1" },
        { name: "apply_mutations_on_fly", path: "/apply#apply_mutations_on_fly", default: "0" },
        { name: "apply_prewhere_after_final", path: "/apply#apply_prewhere_after_final", default: "0" },
        { name: "apply_row_policy_after_final", path: "/apply#apply_row_policy_after_final", default: "1" },
        { name: "apply_settings_from_server", path: "/apply#apply_settings_from_server", default: "1" },
        { name: "apply_string_filters_during_scan", path: "/apply#apply_string_filters_during_scan", default: "1" }
      ],
      children: []
    },
    {
      label: "apply_patch_parts_*",
      count: 2,
      settings: [
        { name: "apply_patch_parts", path: "/apply-patch-parts#apply_patch_parts", default: "1" },
        { name: "apply_patch_parts_join_cache_buckets", path: "/apply-patch-parts#apply_patch_parts_join_cache_buckets", default: "8" }
      ],
      children: []
    },
    {
      label: "ast_fuzzer_*",
      count: 3,
      settings: [
        { name: "ast_fuzzer_any_query", path: "/ast-fuzzer#ast_fuzzer_any_query", default: "0" },
        { name: "ast_fuzzer_oracle", path: "/ast-fuzzer#ast_fuzzer_oracle", default: "0" },
        { name: "ast_fuzzer_runs", path: "/ast-fuzzer#ast_fuzzer_runs", default: "0" }
      ],
      children: []
    },
    {
      label: "asterisk_include_*",
      count: 3,
      settings: [
        { name: "asterisk_include_alias_columns", path: "/asterisk-include#asterisk_include_alias_columns", default: "0" },
        { name: "asterisk_include_materialized_columns", path: "/asterisk-include#asterisk_include_materialized_columns", default: "0" },
        { name: "asterisk_include_virtual_columns", path: "/asterisk-include#asterisk_include_virtual_columns", default: "0" }
      ],
      children: []
    },
    {
      label: "async_*",
      count: 2,
      settings: [
        { name: "async_query_sending_for_remote", path: "/async#async_query_sending_for_remote", default: "1" },
        { name: "async_socket_for_remote", path: "/async#async_socket_for_remote", default: "1" }
      ],
      children: []
    },
    {
      label: "async_insert_*",
      count: 12,
      settings: [
        { name: "async_insert", path: "/async-insert#async_insert", default: "1" },
        { name: "async_insert_busy_timeout_decrease_rate", path: "/async-insert#async_insert_busy_timeout_decrease_rate", default: "0.2" },
        { name: "async_insert_busy_timeout_increase_rate", path: "/async-insert#async_insert_busy_timeout_increase_rate", default: "0.2" },
        { name: "async_insert_busy_timeout_max_ms", path: "/async-insert#async_insert_busy_timeout_max_ms", default: "200" },
        { name: "async_insert_busy_timeout_min_ms", path: "/async-insert#async_insert_busy_timeout_min_ms", default: "50" },
        { name: "async_insert_deduplicate", path: "/async-insert#async_insert_deduplicate", default: "0" },
        { name: "async_insert_max_data_size", path: "/async-insert#async_insert_max_data_size", default: "10485760" },
        { name: "async_insert_max_query_number", path: "/async-insert#async_insert_max_query_number", default: "450" },
        { name: "async_insert_poll_timeout_ms", path: "/async-insert#async_insert_poll_timeout_ms", default: "10" },
        { name: "async_insert_select_as_async_insert", path: "/async-insert#async_insert_select_as_async_insert", default: "1" },
        { name: "async_insert_use_adaptive_busy_timeout", path: "/async-insert#async_insert_use_adaptive_busy_timeout", default: "1" },
        { name: "async_insert_use_deduplication_cache", path: "/async-insert#async_insert_use_deduplication_cache", default: "1" }
      ],
      children: []
    },
    {
      label: "automatic_parallel_*",
      count: 9,
      settings: [
        { name: "automatic_parallel_replicas_ignore_thresholds", path: "/automatic-parallel#automatic_parallel_replicas_ignore_thresholds", default: "0" },
        { name: "automatic_parallel_replicas_max_counted_ranges", path: "/automatic-parallel#automatic_parallel_replicas_max_counted_ranges", default: "1000000" },
        { name: "automatic_parallel_replicas_max_duplicated_read_ratio", path: "/automatic-parallel#automatic_parallel_replicas_max_duplicated_read_ratio", default: "0.5" },
        { name: "automatic_parallel_replicas_min_bytes_per_replica", path: "/automatic-parallel#automatic_parallel_replicas_min_bytes_per_replica", default: "auto" },
        { name: "automatic_parallel_replicas_min_bytes_per_replica_thread", path: "/automatic-parallel#automatic_parallel_replicas_min_bytes_per_replica_thread", default: "16777216" },
        { name: "automatic_parallel_replicas_mode", path: "/automatic-parallel#automatic_parallel_replicas_mode", default: "0" },
        { name: "automatic_parallel_replicas_remember_boundary", path: "/automatic-parallel#automatic_parallel_replicas_remember_boundary", default: "1" },
        { name: "automatic_parallel_replicas_statistics_drift_ratio", path: "/automatic-parallel#automatic_parallel_replicas_statistics_drift_ratio", default: "1.5" },
        { name: "automatic_parallel_replicas_undecided_retry_after_executions", path: "/automatic-parallel#automatic_parallel_replicas_undecided_retry_after_executions", default: "10" }
      ],
      children: []
    },
    {
      label: "azure_*",
      count: 15,
      settings: [
        { name: "azure_allow_parallel_part_upload", path: "/azure#azure_allow_parallel_part_upload", default: "1" },
        { name: "azure_check_objects_after_upload", path: "/azure#azure_check_objects_after_upload", default: "0" },
        { name: "azure_connect_timeout_ms", path: "/azure#azure_connect_timeout_ms", default: "1000" },
        { name: "azure_create_new_file_on_insert", path: "/azure#azure_create_new_file_on_insert", default: "0" },
        { name: "azure_ignore_file_doesnt_exist", path: "/azure#azure_ignore_file_doesnt_exist", default: "0" },
        { name: "azure_list_object_keys_size", path: "/azure#azure_list_object_keys_size", default: "1000" },
        { name: "azure_min_upload_part_size", path: "/azure#azure_min_upload_part_size", default: "16777216" },
        { name: "azure_request_timeout_ms", path: "/azure#azure_request_timeout_ms", default: "30000" },
        { name: "azure_skip_empty_files", path: "/azure#azure_skip_empty_files", default: "0" },
        { name: "azure_skip_hidden_files", path: "/azure#azure_skip_hidden_files", default: "0" },
        { name: "azure_strict_upload_part_size", path: "/azure#azure_strict_upload_part_size", default: "0" },
        { name: "azure_throw_on_zero_files_match", path: "/azure#azure_throw_on_zero_files_match", default: "0" },
        { name: "azure_truncate_on_insert", path: "/azure#azure_truncate_on_insert", default: "0" },
        { name: "azure_use_adaptive_timeouts", path: "/azure#azure_use_adaptive_timeouts", default: "1" },
        { name: "azure_validate_etag_on_read", path: "/azure#azure_validate_etag_on_read", default: "1" }
      ],
      children: []
    },
    {
      label: "azure_max_*",
      count: 12,
      settings: [
        { name: "azure_max_blocks_in_multipart_upload", path: "/azure-max#azure_max_blocks_in_multipart_upload", default: "50000" },
        { name: "azure_max_get_burst", path: "/azure-max#azure_max_get_burst", default: "0" },
        { name: "azure_max_get_rps", path: "/azure-max#azure_max_get_rps", default: "0" },
        { name: "azure_max_inflight_parts_for_one_file", path: "/azure-max#azure_max_inflight_parts_for_one_file", default: "20" },
        { name: "azure_max_put_burst", path: "/azure-max#azure_max_put_burst", default: "0" },
        { name: "azure_max_put_rps", path: "/azure-max#azure_max_put_rps", default: "0" },
        { name: "azure_max_redirects", path: "/azure-max#azure_max_redirects", default: "10" },
        { name: "azure_max_single_part_copy_size", path: "/azure-max#azure_max_single_part_copy_size", default: "268435456" },
        { name: "azure_max_single_part_upload_size", path: "/azure-max#azure_max_single_part_upload_size", default: "33554432" },
        { name: "azure_max_single_read_retries", path: "/azure-max#azure_max_single_read_retries", default: "4" },
        { name: "azure_max_unexpected_write_error_retries", path: "/azure-max#azure_max_unexpected_write_error_retries", default: "4" },
        { name: "azure_max_upload_part_size", path: "/azure-max#azure_max_upload_part_size", default: "5368709120" }
      ],
      children: []
    },
    {
      label: "azure_sdk_*",
      count: 3,
      settings: [
        { name: "azure_sdk_max_retries", path: "/azure-sdk#azure_sdk_max_retries", default: "10" },
        { name: "azure_sdk_retry_initial_backoff_ms", path: "/azure-sdk#azure_sdk_retry_initial_backoff_ms", default: "10" },
        { name: "azure_sdk_retry_max_backoff_ms", path: "/azure-sdk#azure_sdk_retry_max_backoff_ms", default: "1000" }
      ],
      children: []
    },
    {
      label: "azure_upload_*",
      count: 2,
      settings: [
        { name: "azure_upload_part_size_multiply_factor", path: "/azure-upload#azure_upload_part_size_multiply_factor", default: "2" },
        { name: "azure_upload_part_size_multiply_parts_count_threshold", path: "/azure-upload#azure_upload_part_size_multiply_parts_count_threshold", default: "500" }
      ],
      children: []
    },
    {
      label: "backup_restore_*",
      count: 16,
      settings: [
        { name: "backup_restore_batch_size_for_keeper_multi", path: "/backup-restore#backup_restore_batch_size_for_keeper_multi", default: "1000" },
        { name: "backup_restore_batch_size_for_keeper_multiread", path: "/backup-restore#backup_restore_batch_size_for_keeper_multiread", default: "10000" },
        { name: "backup_restore_failure_after_host_disconnected_for_seconds", path: "/backup-restore#backup_restore_failure_after_host_disconnected_for_seconds", default: "3600" },
        { name: "backup_restore_finish_timeout_after_error_sec", path: "/backup-restore#backup_restore_finish_timeout_after_error_sec", default: "180" },
        { name: "backup_restore_keeper_fault_injection_probability", path: "/backup-restore#backup_restore_keeper_fault_injection_probability", default: "0" },
        { name: "backup_restore_keeper_fault_injection_seed", path: "/backup-restore#backup_restore_keeper_fault_injection_seed", default: "0" },
        { name: "backup_restore_keeper_max_retries", path: "/backup-restore#backup_restore_keeper_max_retries", default: "1000" },
        { name: "backup_restore_keeper_max_retries_while_handling_error", path: "/backup-restore#backup_restore_keeper_max_retries_while_handling_error", default: "20" },
        { name: "backup_restore_keeper_max_retries_while_initializing", path: "/backup-restore#backup_restore_keeper_max_retries_while_initializing", default: "20" },
        { name: "backup_restore_keeper_retry_initial_backoff_ms", path: "/backup-restore#backup_restore_keeper_retry_initial_backoff_ms", default: "100" },
        { name: "backup_restore_keeper_retry_max_backoff_ms", path: "/backup-restore#backup_restore_keeper_retry_max_backoff_ms", default: "5000" },
        { name: "backup_restore_keeper_value_max_size", path: "/backup-restore#backup_restore_keeper_value_max_size", default: "1048576" },
        { name: "backup_restore_s3_retry_attempts", path: "/backup-restore#backup_restore_s3_retry_attempts", default: "1000" },
        { name: "backup_restore_s3_retry_initial_backoff_ms", path: "/backup-restore#backup_restore_s3_retry_initial_backoff_ms", default: "25" },
        { name: "backup_restore_s3_retry_jitter_factor", path: "/backup-restore#backup_restore_s3_retry_jitter_factor", default: "0.1" },
        { name: "backup_restore_s3_retry_max_backoff_ms", path: "/backup-restore#backup_restore_s3_retry_max_backoff_ms", default: "5000" }
      ],
      children: []
    },
    {
      label: "bigquery_*",
      count: 2,
      settings: [
        { name: "bigquery_storage_read_api_filter_push_down", path: "/bigquery#bigquery_storage_read_api_filter_push_down", default: "1" },
        { name: "bigquery_use_storage_read_api", path: "/bigquery#bigquery_use_storage_read_api", default: "0" }
      ],
      children: []
    },
    {
      label: "cast_*",
      count: 2,
      settings: [
        { name: "cast_ipv4_ipv6_default_on_conversion_error", path: "/cast#cast_ipv4_ipv6_default_on_conversion_error", default: "0" },
        { name: "cast_keep_nullable", path: "/cast#cast_keep_nullable", default: "0" }
      ],
      children: []
    },
    {
      label: "cast_string_*",
      count: 3,
      settings: [
        { name: "cast_string_to_date_time_mode", path: "/cast-string#cast_string_to_date_time_mode", default: "best_effort" },
        { name: "cast_string_to_dynamic_use_inference", path: "/cast-string#cast_string_to_dynamic_use_inference", default: "0" },
        { name: "cast_string_to_variant_use_inference", path: "/cast-string#cast_string_to_variant_use_inference", default: "1" }
      ],
      children: []
    },
    {
      label: "check_*",
      count: 4,
      settings: [
        { name: "check_named_collection_dependencies", path: "/check#check_named_collection_dependencies", default: "1" },
        { name: "check_query_single_value_result", path: "/check#check_query_single_value_result", default: "0" },
        { name: "check_referential_table_dependencies", path: "/check#check_referential_table_dependencies", default: "0" },
        { name: "check_table_dependencies", path: "/check#check_table_dependencies", default: "1" }
      ],
      children: []
    },
    {
      label: "cloud_mode_*",
      count: 2,
      settings: [
        { name: "cloud_mode", path: "/cloud-mode#cloud_mode", default: "0" },
        { name: "cloud_mode_engine", path: "/cloud-mode#cloud_mode_engine", default: "1" }
      ],
      children: []
    },
    {
      label: "cluster_*",
      count: 3,
      settings: [
        { name: "cluster_for_parallel_replicas", path: "/cluster#cluster_for_parallel_replicas", default: '""' },
        { name: "cluster_function_process_archive_on_multiple_nodes", path: "/cluster#cluster_function_process_archive_on_multiple_nodes", default: "1" },
        { name: "cluster_function_wait_for_replica_ms", path: "/cluster#cluster_function_wait_for_replica_ms", default: "0" }
      ],
      children: []
    },
    {
      label: "cluster_table_*",
      count: 4,
      settings: [
        { name: "cluster_table_function_buckets_batch_size", path: "/cluster-table#cluster_table_function_buckets_batch_size", default: "0" },
        { name: "cluster_table_function_pushed_down_filter", path: "/cluster-table#cluster_table_function_pushed_down_filter", default: '""' },
        { name: "cluster_table_function_split_by_split_offsets", path: "/cluster-table#cluster_table_function_split_by_split_offsets", default: "0" },
        { name: "cluster_table_function_split_granularity", path: "/cluster-table#cluster_table_function_split_granularity", default: "file" }
      ],
      children: []
    },
    {
      label: "collect_hash_*",
      count: 2,
      settings: [
        { name: "collect_hash_table_stats_during_aggregation", path: "/collect-hash#collect_hash_table_stats_during_aggregation", default: "1" },
        { name: "collect_hash_table_stats_during_joins", path: "/collect-hash#collect_hash_table_stats_during_joins", default: "1" }
      ],
      children: []
    },
    {
      label: "columns_cache_*",
      count: 2,
      settings: [
        { name: "columns_cache_max_bytes_to_write_to_cache", path: "/columns-cache#columns_cache_max_bytes_to_write_to_cache", default: "0" },
        { name: "columns_cache_max_estimated_bytes_to_write_to_cache", path: "/columns-cache#columns_cache_max_estimated_bytes_to_write_to_cache", default: "0" }
      ],
      children: []
    },
    {
      label: "compatibility_*",
      count: 2,
      settings: [
        { name: "compatibility", path: "/compatibility#compatibility", default: '""' },
        { name: "compatibility_s3_presigned_url_query_in_path", path: "/compatibility#compatibility_s3_presigned_url_query_in_path", default: "0" }
      ],
      children: []
    },
    {
      label: "compatibility_ignore_*",
      count: 2,
      settings: [
        { name: "compatibility_ignore_auto_increment_in_create_table", path: "/compatibility-ignore#compatibility_ignore_auto_increment_in_create_table", default: "0" },
        { name: "compatibility_ignore_collation_in_create_table", path: "/compatibility-ignore#compatibility_ignore_collation_in_create_table", default: "1" }
      ],
      children: []
    },
    {
      label: "compile_*",
      count: 5,
      settings: [
        { name: "compile_aggregate_expressions", path: "/compile#compile_aggregate_expressions", default: "1" },
        { name: "compile_expressions", path: "/compile#compile_expressions", default: "1" },
        { name: "compile_regular_expressions", path: "/compile#compile_regular_expressions", default: "1" },
        { name: "compile_regular_expressions_to_bitstreams", path: "/compile#compile_regular_expressions_to_bitstreams", default: "0" },
        { name: "compile_sort_description", path: "/compile#compile_sort_description", default: "1" }
      ],
      children: []
    },
    {
      label: "connect_timeout_*",
      count: 3,
      settings: [
        { name: "connect_timeout", path: "/connect-timeout#connect_timeout", default: "10" },
        { name: "connect_timeout_with_failover_ms", path: "/connect-timeout#connect_timeout_with_failover_ms", default: "1000" },
        { name: "connect_timeout_with_failover_secure_ms", path: "/connect-timeout#connect_timeout_with_failover_secure_ms", default: "1000" }
      ],
      children: []
    },
    {
      label: "correlated_subqueries_*",
      count: 3,
      settings: [
        { name: "correlated_subqueries_default_join_kind", path: "/correlated-subqueries#correlated_subqueries_default_join_kind", default: "right" },
        { name: "correlated_subqueries_substitute_equivalent_expressions", path: "/correlated-subqueries#correlated_subqueries_substitute_equivalent_expressions", default: "1" },
        { name: "correlated_subqueries_use_in_memory_buffer", path: "/correlated-subqueries#correlated_subqueries_use_in_memory_buffer", default: "1" }
      ],
      children: []
    },
    { label: "count_distinct_*", count: 1, settings: [{ name: "count_distinct_implementation", path: "/count-distinct#count_distinct_implementation", default: "uniqExact" }], children: [] },
    {
      label: "create_*",
      count: 5,
      settings: [
        { name: "create_if_not_exists", path: "/create#create_if_not_exists", default: "0" },
        { name: "create_index_ignore_unique", path: "/create#create_index_ignore_unique", default: "0" },
        { name: "create_replicated_merge_tree_fault_injection_probability", path: "/create#create_replicated_merge_tree_fault_injection_probability", default: "0" },
        { name: "create_table_empty_primary_key_by_default", path: "/create#create_table_empty_primary_key_by_default", default: "1" },
        { name: "create_token_default_ttl_seconds", path: "/create#create_token_default_ttl_seconds", default: "1800" }
      ],
      children: []
    },
    {
      label: "cross_join_*",
      count: 2,
      settings: [
        { name: "cross_join_min_bytes_to_compress", path: "/cross-join#cross_join_min_bytes_to_compress", default: "1073741824" },
        { name: "cross_join_min_rows_to_compress", path: "/cross-join#cross_join_min_rows_to_compress", default: "10000000" }
      ],
      children: []
    },
    {
      label: "database_*",
      count: 4,
      settings: [
        { name: "database", path: "/database#database", default: '""' },
        { name: "database_atomic_wait_for_drop_and_detach_synchronously", path: "/database#database_atomic_wait_for_drop_and_detach_synchronously", default: "0" },
        { name: "database_datalake_require_metadata_access", path: "/database#database_datalake_require_metadata_access", default: "1" },
        { name: "database_shared_drop_table_delay_seconds", path: "/database#database_shared_drop_table_delay_seconds", default: "28800" }
      ],
      children: []
    },
    {
      label: "database_replicated_*",
      count: 7,
      settings: [
        { name: "database_replicated_allow_explicit_uuid", path: "/database-replicated#database_replicated_allow_explicit_uuid", default: "0" },
        { name: "database_replicated_allow_heavy_create", path: "/database-replicated#database_replicated_allow_heavy_create", default: "0" },
        { name: "database_replicated_allow_only_replicated_engine", path: "/database-replicated#database_replicated_allow_only_replicated_engine", default: "0" },
        { name: "database_replicated_allow_replicated_engine_arguments", path: "/database-replicated#database_replicated_allow_replicated_engine_arguments", default: "0" },
        { name: "database_replicated_always_detach_permanently", path: "/database-replicated#database_replicated_always_detach_permanently", default: "0" },
        { name: "database_replicated_enforce_synchronous_settings", path: "/database-replicated#database_replicated_enforce_synchronous_settings", default: "0" },
        { name: "database_replicated_initial_query_timeout_sec", path: "/database-replicated#database_replicated_initial_query_timeout_sec", default: "300" }
      ],
      children: []
    },
    {
      label: "dead_blobs_*",
      count: 2,
      settings: [
        { name: "dead_blobs_to_delay_insert", path: "/dead-blobs#dead_blobs_to_delay_insert", default: "0" },
        { name: "dead_blobs_to_throw_insert", path: "/dead-blobs#dead_blobs_to_throw_insert", default: "0" }
      ],
      children: []
    },
    {
      label: "deduplicate_insert_*",
      count: 2,
      settings: [
        { name: "deduplicate_insert", path: "/deduplicate-insert#deduplicate_insert", default: "enable" },
        { name: "deduplicate_insert_select", path: "/deduplicate-insert#deduplicate_insert_select", default: "enable_when_possible" }
      ],
      children: []
    },
    {
      label: "default_*",
      count: 8,
      settings: [
        { name: "default_format", path: "/default#default_format", default: '""' },
        { name: "default_materialized_view_sql_security", path: "/default#default_materialized_view_sql_security", default: "DEFINER" },
        { name: "default_max_bytes_in_join", path: "/default#default_max_bytes_in_join", default: "1000000000" },
        { name: "default_normal_view_sql_security", path: "/default#default_normal_view_sql_security", default: "INVOKER" },
        { name: "default_streaming_table_sql_security", path: "/default#default_streaming_table_sql_security", default: "DEFINER" },
        { name: "default_table_engine", path: "/default#default_table_engine", default: "MergeTree" },
        { name: "default_temporary_table_engine", path: "/default#default_temporary_table_engine", default: "Memory" },
        { name: "default_view_definer", path: "/default#default_view_definer", default: "CURRENT_USER" }
      ],
      children: []
    },
    {
      label: "delta_lake_*",
      count: 12,
      settings: [
        { name: "delta_lake_accurate_write_cast", path: "/delta-lake#delta_lake_accurate_write_cast", default: "1" },
        { name: "delta_lake_enable_engine_predicate", path: "/delta-lake#delta_lake_enable_engine_predicate", default: "1" },
        { name: "delta_lake_enable_expression_visitor_logging", path: "/delta-lake#delta_lake_enable_expression_visitor_logging", default: "0" },
        { name: "delta_lake_insert_max_bytes_in_data_file", path: "/delta-lake#delta_lake_insert_max_bytes_in_data_file", default: "1073741824" },
        { name: "delta_lake_insert_max_rows_in_data_file", path: "/delta-lake#delta_lake_insert_max_rows_in_data_file", default: "1000000" },
        { name: "delta_lake_log_metadata", path: "/delta-lake#delta_lake_log_metadata", default: "0" },
        { name: "delta_lake_reload_schema_for_consistency", path: "/delta-lake#delta_lake_reload_schema_for_consistency", default: "0" },
        { name: "delta_lake_report_scan_totals_upfront", path: "/delta-lake#delta_lake_report_scan_totals_upfront", default: "1" },
        { name: "delta_lake_snapshot_end_version", path: "/delta-lake#delta_lake_snapshot_end_version", default: "-1" },
        { name: "delta_lake_snapshot_start_version", path: "/delta-lake#delta_lake_snapshot_start_version", default: "-1" },
        { name: "delta_lake_snapshot_version", path: "/delta-lake#delta_lake_snapshot_version", default: "-1" },
        { name: "delta_lake_throw_on_engine_predicate_error", path: "/delta-lake#delta_lake_throw_on_engine_predicate_error", default: "0" }
      ],
      children: []
    },
    {
      label: "describe_include_*",
      count: 2,
      settings: [
        { name: "describe_include_subcolumns", path: "/describe-include#describe_include_subcolumns", default: "0" },
        { name: "describe_include_virtual_columns", path: "/describe-include#describe_include_virtual_columns", default: "0" }
      ],
      children: []
    },
    {
      label: "dictionary_*",
      count: 3,
      settings: [
        { name: "dictionary_lazy_load", path: "/dictionary#dictionary_lazy_load", default: "auto" },
        { name: "dictionary_use_async_executor", path: "/dictionary#dictionary_use_async_executor", default: "0" },
        { name: "dictionary_validate_primary_key_type", path: "/dictionary#dictionary_validate_primary_key_type", default: "0" }
      ],
      children: []
    },
    {
      label: "distributed_*",
      count: 8,
      settings: [
        { name: "distributed_aggregation_memory_efficient", path: "/distributed#distributed_aggregation_memory_efficient", default: "1" },
        { name: "distributed_connections_pool_size", path: "/distributed#distributed_connections_pool_size", default: "1024" },
        { name: "distributed_foreground_insert", path: "/distributed#distributed_foreground_insert", default: "0" },
        { name: "distributed_group_by_no_merge", path: "/distributed#distributed_group_by_no_merge", default: "0" },
        { name: "distributed_group_by_top_k", path: "/distributed#distributed_group_by_top_k", default: "0" },
        { name: "distributed_insert_skip_read_only_replicas", path: "/distributed#distributed_insert_skip_read_only_replicas", default: "0" },
        { name: "distributed_product_mode", path: "/distributed#distributed_product_mode", default: "deny" },
        { name: "distributed_push_down_limit", path: "/distributed#distributed_push_down_limit", default: "1" }
      ],
      children: []
    },
    {
      label: "distributed_background_*",
      count: 5,
      settings: [
        { name: "distributed_background_insert_batch", path: "/distributed-background#distributed_background_insert_batch", default: "0" },
        { name: "distributed_background_insert_max_sleep_time_ms", path: "/distributed-background#distributed_background_insert_max_sleep_time_ms", default: "30000" },
        { name: "distributed_background_insert_sleep_time_ms", path: "/distributed-background#distributed_background_insert_sleep_time_ms", default: "100" },
        { name: "distributed_background_insert_split_batch_on_failure", path: "/distributed-background#distributed_background_insert_split_batch_on_failure", default: "0" },
        { name: "distributed_background_insert_timeout", path: "/distributed-background#distributed_background_insert_timeout", default: "0" }
      ],
      children: []
    },
    {
      label: "distributed_cache_*",
      count: 32,
      settings: [
        { name: "distributed_cache_alignment", path: "/distributed-cache#distributed_cache_alignment", default: "0" },
        { name: "distributed_cache_bypass_connection_pool", path: "/distributed-cache#distributed_cache_bypass_connection_pool", default: "0" },
        { name: "distributed_cache_client_id", path: "/distributed-cache#distributed_cache_client_id", default: '""' },
        { name: "distributed_cache_connect_backoff_max_ms", path: "/distributed-cache#distributed_cache_connect_backoff_max_ms", default: "50" },
        { name: "distributed_cache_connect_backoff_min_ms", path: "/distributed-cache#distributed_cache_connect_backoff_min_ms", default: "0" },
        { name: "distributed_cache_connect_max_tries", path: "/distributed-cache#distributed_cache_connect_max_tries", default: "5" },
        { name: "distributed_cache_connect_timeout_ms", path: "/distributed-cache#distributed_cache_connect_timeout_ms", default: "50" },
        { name: "distributed_cache_credentials_refresh_period_seconds", path: "/distributed-cache#distributed_cache_credentials_refresh_period_seconds", default: "5" },
        { name: "distributed_cache_data_packet_ack_window", path: "/distributed-cache#distributed_cache_data_packet_ack_window", default: "5" },
        { name: "distributed_cache_discard_connection_if_unread_data", path: "/distributed-cache#distributed_cache_discard_connection_if_unread_data", default: "1" },
        { name: "distributed_cache_fetch_metrics_only_from_current_az", path: "/distributed-cache#distributed_cache_fetch_metrics_only_from_current_az", default: "1" },
        { name: "distributed_cache_file_cache_name", path: "/distributed-cache#distributed_cache_file_cache_name", default: '""' },
        { name: "distributed_cache_log_mode", path: "/distributed-cache#distributed_cache_log_mode", default: "on_error" },
        { name: "distributed_cache_max_unacked_inflight_packets", path: "/distributed-cache#distributed_cache_max_unacked_inflight_packets", default: "10" },
        { name: "distributed_cache_min_bytes_for_seek", path: "/distributed-cache#distributed_cache_min_bytes_for_seek", default: "0" },
        { name: "distributed_cache_min_inflight_bytes_to_discard_connection", path: "/distributed-cache#distributed_cache_min_inflight_bytes_to_discard_connection", default: "4194304" },
        {
          name: "distributed_cache_min_inflight_bytes_to_discard_connection_on_seek",
          path: "/distributed-cache#distributed_cache_min_inflight_bytes_to_discard_connection_on_seek",
          default: "4194304"
        },
        { name: "distributed_cache_pool_behaviour_on_limit", path: "/distributed-cache#distributed_cache_pool_behaviour_on_limit", default: "wait" },
        { name: "distributed_cache_prefer_bigger_buffer_size", path: "/distributed-cache#distributed_cache_prefer_bigger_buffer_size", default: "0" },
        { name: "distributed_cache_read_only_from_current_az", path: "/distributed-cache#distributed_cache_read_only_from_current_az", default: "1" },
        { name: "distributed_cache_read_request_max_tries", path: "/distributed-cache#distributed_cache_read_request_max_tries", default: "10" },
        { name: "distributed_cache_receive_response_wait_milliseconds", path: "/distributed-cache#distributed_cache_receive_response_wait_milliseconds", default: "60000" },
        { name: "distributed_cache_receive_timeout_milliseconds", path: "/distributed-cache#distributed_cache_receive_timeout_milliseconds", default: "10000" },
        { name: "distributed_cache_receive_timeout_ms", path: "/distributed-cache#distributed_cache_receive_timeout_ms", default: "3000" },
        { name: "distributed_cache_registry_show_certificate_and_signature", path: "/distributed-cache#distributed_cache_registry_show_certificate_and_signature", default: "0" },
        { name: "distributed_cache_retry_range", path: "/distributed-cache#distributed_cache_retry_range", default: "16777216" },
        { name: "distributed_cache_send_timeout_ms", path: "/distributed-cache#distributed_cache_send_timeout_ms", default: "3000" },
        { name: "distributed_cache_tcp_keep_alive_timeout_ms", path: "/distributed-cache#distributed_cache_tcp_keep_alive_timeout_ms", default: "2900" },
        { name: "distributed_cache_throw_on_error", path: "/distributed-cache#distributed_cache_throw_on_error", default: "0" },
        { name: "distributed_cache_use_clients_cache_for_read", path: "/distributed-cache#distributed_cache_use_clients_cache_for_read", default: "1" },
        { name: "distributed_cache_wait_connection_from_pool_milliseconds", path: "/distributed-cache#distributed_cache_wait_connection_from_pool_milliseconds", default: "100" },
        { name: "distributed_cache_write_request_max_tries", path: "/distributed-cache#distributed_cache_write_request_max_tries", default: "10" }
      ],
      children: []
    },
    {
      label: "distributed_ddl_*",
      count: 3,
      settings: [
        { name: "distributed_ddl_entry_format_version", path: "/distributed-ddl#distributed_ddl_entry_format_version", default: "5" },
        { name: "distributed_ddl_output_mode", path: "/distributed-ddl#distributed_ddl_output_mode", default: "throw" },
        { name: "distributed_ddl_task_timeout", path: "/distributed-ddl#distributed_ddl_task_timeout", default: "180" }
      ],
      children: []
    },
    {
      label: "distributed_index_analysis_*",
      count: 4,
      settings: [
        { name: "distributed_index_analysis", path: "/distributed-index-analysis#distributed_index_analysis", default: "0" },
        { name: "distributed_index_analysis_for_non_shared_merge_tree", path: "/distributed-index-analysis#distributed_index_analysis_for_non_shared_merge_tree", default: "0" },
        { name: "distributed_index_analysis_on_stateless_workers", path: "/distributed-index-analysis#distributed_index_analysis_on_stateless_workers", default: "0" },
        { name: "distributed_index_analysis_only_on_coordinator", path: "/distributed-index-analysis#distributed_index_analysis_only_on_coordinator", default: "0" }
      ],
      children: []
    },
    {
      label: "distributed_plan_*",
      count: 22,
      settings: [
        { name: "distributed_plan_default_reader_bucket_count", path: "/distributed-plan#distributed_plan_default_reader_bucket_count", default: "0" },
        { name: "distributed_plan_default_shuffle_join_bucket_count", path: "/distributed-plan#distributed_plan_default_shuffle_join_bucket_count", default: "8" },
        { name: "distributed_plan_exchange_compression_method", path: "/distributed-plan#distributed_plan_exchange_compression_method", default: "LZ4" },
        { name: "distributed_plan_exchange_max_held_state_packet_bytes", path: "/distributed-plan#distributed_plan_exchange_max_held_state_packet_bytes", default: "65536" },
        { name: "distributed_plan_exchange_max_packet_bytes", path: "/distributed-plan#distributed_plan_exchange_max_packet_bytes", default: "268435456" },
        { name: "distributed_plan_exchange_zstd_compression_level", path: "/distributed-plan#distributed_plan_exchange_zstd_compression_level", default: "1" },
        { name: "distributed_plan_execute_locally", path: "/distributed-plan#distributed_plan_execute_locally", default: "0" },
        { name: "distributed_plan_fallback_to_local_execution", path: "/distributed-plan#distributed_plan_fallback_to_local_execution", default: "1" },
        { name: "distributed_plan_force_exchange_kind", path: "/distributed-plan#distributed_plan_force_exchange_kind", default: '""' },
        { name: "distributed_plan_force_shuffle_aggregation", path: "/distributed-plan#distributed_plan_force_shuffle_aggregation", default: "0" },
        { name: "distributed_plan_join_runtime_filters", path: "/distributed-plan#distributed_plan_join_runtime_filters", default: "0" },
        { name: "distributed_plan_max_buffered_log_rows", path: "/distributed-plan#distributed_plan_max_buffered_log_rows", default: "100000" },
        { name: "distributed_plan_max_rows_to_broadcast", path: "/distributed-plan#distributed_plan_max_rows_to_broadcast", default: "20000" },
        { name: "distributed_plan_min_rows_per_reader", path: "/distributed-plan#distributed_plan_min_rows_per_reader", default: "1000000" },
        { name: "distributed_plan_optimize_exchanges", path: "/distributed-plan#distributed_plan_optimize_exchanges", default: "1" },
        { name: "distributed_plan_partial_aggregation_before_shuffle", path: "/distributed-plan#distributed_plan_partial_aggregation_before_shuffle", default: "1" },
        { name: "distributed_plan_prefer_replicas_over_workers", path: "/distributed-plan#distributed_plan_prefer_replicas_over_workers", default: "0" },
        { name: "distributed_plan_read_in_order", path: "/distributed-plan#distributed_plan_read_in_order", default: "0" },
        { name: "distributed_plan_worker_cluster", path: "/distributed-plan#distributed_plan_worker_cluster", default: '""' },
        { name: "distributed_plan_worker_query_lease_ms", path: "/distributed-plan#distributed_plan_worker_query_lease_ms", default: "10000" },
        { name: "distributed_plan_workers_num", path: "/distributed-plan#distributed_plan_workers_num", default: "0" },
        { name: "distributed_plan_workers_provisioning_timeout_ms", path: "/distributed-plan#distributed_plan_workers_provisioning_timeout_ms", default: "10000" }
      ],
      children: []
    },
    {
      label: "distributed_replica_*",
      count: 3,
      settings: [
        { name: "distributed_replica_error_cap", path: "/distributed-replica#distributed_replica_error_cap", default: "1000" },
        { name: "distributed_replica_error_half_life", path: "/distributed-replica#distributed_replica_error_half_life", default: "60" },
        { name: "distributed_replica_max_ignored_errors", path: "/distributed-replica#distributed_replica_max_ignored_errors", default: "0" }
      ],
      children: []
    },
    {
      label: "empty_result_*",
      count: 2,
      settings: [
        { name: "empty_result_for_aggregation_by_constant_keys_on_empty_set", path: "/empty-result#empty_result_for_aggregation_by_constant_keys_on_empty_set", default: "1" },
        { name: "empty_result_for_aggregation_by_empty_set", path: "/empty-result#empty_result_for_aggregation_by_empty_set", default: "0" }
      ],
      children: []
    },
    {
      label: "enable_*",
      count: 89,
      settings: [
        { name: "enable_adaptive_aggregator", path: "/enable#enable_adaptive_aggregator", default: "1" },
        { name: "enable_add_distinct_to_in_subqueries", path: "/enable#enable_add_distinct_to_in_subqueries", default: "0" },
        { name: "enable_amac_in_hash_join", path: "/enable#enable_amac_in_hash_join", default: "auto" },
        { name: "enable_automatic_decision_for_merging_across_partitions_for_final", path: "/enable#enable_automatic_decision_for_merging_across_partitions_for_final", default: "1" },
        { name: "enable_cascades_optimizer", path: "/enable#enable_cascades_optimizer", default: "0" },
        { name: "enable_cleanup_old_data_files_compaction", path: "/enable#enable_cleanup_old_data_files_compaction", default: "0" },
        { name: "enable_database_hms_catalog", path: "/enable#enable_database_hms_catalog", default: "0" },
        { name: "enable_database_materialized_postgresql", path: "/enable#enable_database_materialized_postgresql", default: "0" },
        { name: "enable_database_paimon_rest_catalog", path: "/enable#enable_database_paimon_rest_catalog", default: "0" },
        { name: "enable_early_constant_folding", path: "/enable#enable_early_constant_folding", default: "1" },
        { name: "enable_elasticsearch", path: "/enable#enable_elasticsearch", default: "0" },
        { name: "enable_eval_table_function", path: "/enable#enable_eval_table_function", default: "0" },
        { name: "enable_extended_results_for_datetime_functions", path: "/enable#enable_extended_results_for_datetime_functions", default: "0" },
        { name: "enable_fixed_and_packed_string_keys_in_aggregation", path: "/enable#enable_fixed_and_packed_string_keys_in_aggregation", default: "1" },
        { name: "enable_full_text_index", path: "/enable#enable_full_text_index", default: "1" },
        { name: "enable_function_early_short_circuit", path: "/enable#enable_function_early_short_circuit", default: "0" },
        { name: "enable_funnel_functions", path: "/enable#enable_funnel_functions", default: "0" },
        { name: "enable_gdeflate_codec", path: "/enable#enable_gdeflate_codec", default: "0" },
        { name: "enable_global_with_statement", path: "/enable#enable_global_with_statement", default: "1" },
        { name: "enable_group_by_top_k_dynamic_filtering", path: "/enable#enable_group_by_top_k_dynamic_filtering", default: "1" },
        { name: "enable_group_by_top_k_optimization", path: "/enable#enable_group_by_top_k_optimization", default: "1" },
        { name: "enable_hash_join_row_store", path: "/enable#enable_hash_join_row_store", default: "1" },
        { name: "enable_hdfs_pread", path: "/enable#enable_hdfs_pread", default: "1" },
        { name: "enable_http_compression", path: "/enable#enable_http_compression", default: "1" },
        { name: "enable_identifier_resolve_cache", path: "/enable#enable_identifier_resolve_cache", default: "1" },
        { name: "enable_ipcrypt", path: "/enable#enable_ipcrypt", default: "0" },
        { name: "enable_job_stack_trace", path: "/enable#enable_job_stack_trace", default: "0" },
        { name: "enable_json_ast_dialect", path: "/enable#enable_json_ast_dialect", default: "0" },
        { name: "enable_json_lazy_type_hints", path: "/enable#enable_json_lazy_type_hints", default: "0" },
        { name: "enable_keyed_recursive_cte", path: "/enable#enable_keyed_recursive_cte", default: "0" },
        { name: "enable_kusto_dialect", path: "/enable#enable_kusto_dialect", default: "0" },
        { name: "enable_lateral_join", path: "/enable#enable_lateral_join", default: "0" },
        { name: "enable_lazy_columns_replication", path: "/enable#enable_lazy_columns_replication", default: "1" },
        { name: "enable_logsql_dialect", path: "/enable#enable_logsql_dialect", default: "0" },
        { name: "enable_materialized_cte", path: "/enable#enable_materialized_cte", default: "0" },
        { name: "enable_materialized_postgresql_table", path: "/enable#enable_materialized_postgresql_table", default: "0" },
        { name: "enable_memory_bound_merging_of_aggregation_results", path: "/enable#enable_memory_bound_merging_of_aggregation_results", default: "1" },
        { name: "enable_minlz_codec", path: "/enable#enable_minlz_codec", default: "0" },
        { name: "enable_misa77_codec", path: "/enable#enable_misa77_codec", default: "0" },
        { name: "enable_mssql", path: "/enable#enable_mssql", default: "0" },
        { name: "enable_multiple_prewhere_read_steps", path: "/enable#enable_multiple_prewhere_read_steps", default: "1" },
        { name: "enable_named_columns_in_function_tuple", path: "/enable#enable_named_columns_in_function_tuple", default: "0" },
        { name: "enable_nullable_tuple_type", path: "/enable#enable_nullable_tuple_type", default: "1" },
        { name: "enable_object_storage_queue_hive_partitioning", path: "/enable#enable_object_storage_queue_hive_partitioning", default: "0" },
        { name: "enable_oracle", path: "/enable#enable_oracle", default: "0" },
        { name: "enable_order_by_all", path: "/enable#enable_order_by_all", default: "1" },
        { name: "enable_packed_string_keys_in_aggregation", path: "/enable#enable_packed_string_keys_in_aggregation", default: "1" },
        { name: "enable_packed_string_keys_in_hash_join", path: "/enable#enable_packed_string_keys_in_hash_join", default: "1" },
        { name: "enable_paimon_storage_engine", path: "/enable#enable_paimon_storage_engine", default: "0" },
        { name: "enable_parsing_to_custom_serialization", path: "/enable#enable_parsing_to_custom_serialization", default: "1" },
        { name: "enable_pco_codec", path: "/enable#enable_pco_codec", default: "0" },
        { name: "enable_polyglot_dialect", path: "/enable#enable_polyglot_dialect", default: "0" },
        { name: "enable_producing_buckets_out_of_order_in_aggregation", path: "/enable#enable_producing_buckets_out_of_order_in_aggregation", default: "1" },
        { name: "enable_prql_dialect", path: "/enable#enable_prql_dialect", default: "0" },
        { name: "enable_pulsar", path: "/enable#enable_pulsar", default: "0" },
        { name: "enable_quantized_codec", path: "/enable#enable_quantized_codec", default: "0" },
        { name: "enable_reads_from_columns_cache", path: "/enable#enable_reads_from_columns_cache", default: "1" },
        { name: "enable_reads_from_query_cache", path: "/enable#enable_reads_from_query_cache", default: "1" },
        { name: "enable_reads_from_query_cache_on_disk", path: "/enable#enable_reads_from_query_cache_on_disk", default: "1" },
        { name: "enable_robin_hood_hash_for_joins", path: "/enable#enable_robin_hood_hash_for_joins", default: "0" },
        { name: "enable_robin_hood_hash_under_memory_pressure", path: "/enable#enable_robin_hood_hash_under_memory_pressure", default: "1" },
        { name: "enable_s3_requests_logging", path: "/enable#enable_s3_requests_logging", default: "0" },
        { name: "enable_scalar_subquery_optimization", path: "/enable#enable_scalar_subquery_optimization", default: "1" },
        { name: "enable_scopes_for_with_statement", path: "/enable#enable_scopes_for_with_statement", default: "1" },
        { name: "enable_shared_storage_snapshot_in_query", path: "/enable#enable_shared_storage_snapshot_in_query", default: "1" },
        { name: "enable_sharing_sets_for_mutations", path: "/enable#enable_sharing_sets_for_mutations", default: "1" },
        { name: "enable_streaming_queries", path: "/enable#enable_streaming_queries", default: "0" },
        { name: "enable_subcolumn_codecs", path: "/enable#enable_subcolumn_codecs", default: "0" },
        { name: "enable_substrait", path: "/enable#enable_substrait", default: "0" },
        { name: "enable_sz3_codec", path: "/enable#enable_sz3_codec", default: "0" },
        { name: "enable_t64_codec_mask_variants", path: "/enable#enable_t64_codec_mask_variants", default: "0" },
        { name: "enable_table_namespaces", path: "/enable#enable_table_namespaces", default: "0" },
        { name: "enable_time_series_aggregate_functions", path: "/enable#enable_time_series_aggregate_functions", default: "0" },
        { name: "enable_time_series_table", path: "/enable#enable_time_series_table", default: "0" },
        { name: "enable_time_time64_type", path: "/enable#enable_time_time64_type", default: "1" },
        { name: "enable_trino_dialect", path: "/enable#enable_trino_dialect", default: "0" },
        { name: "enable_unaligned_array_join", path: "/enable#enable_unaligned_array_join", default: "0" },
        { name: "enable_unique_key", path: "/enable#enable_unique_key", default: "0" },
        { name: "enable_url_encoding", path: "/enable#enable_url_encoding", default: "0" },
        { name: "enable_vertical_final", path: "/enable#enable_vertical_final", default: "1" },
        { name: "enable_wallaby_codec", path: "/enable#enable_wallaby_codec", default: "0" },
        { name: "enable_writes_to_columns_cache", path: "/enable#enable_writes_to_columns_cache", default: "1" },
        { name: "enable_writes_to_query_cache", path: "/enable#enable_writes_to_query_cache", default: "1" },
        { name: "enable_writes_to_query_cache_on_disk", path: "/enable#enable_writes_to_query_cache_on_disk", default: "1" },
        { name: "enable_xgboost", path: "/enable#enable_xgboost", default: "0" },
        { name: "enable_ytsaurus_dictionary_source", path: "/enable#enable_ytsaurus_dictionary_source", default: "0" },
        { name: "enable_ytsaurus_table_engine", path: "/enable#enable_ytsaurus_table_engine", default: "0" },
        { name: "enable_ytsaurus_table_function", path: "/enable#enable_ytsaurus_table_function", default: "0" },
        { name: "enable_zxc_codec", path: "/enable#enable_zxc_codec", default: "0" }
      ],
      children: []
    },
    {
      label: "enable_blob_storage_log_*",
      count: 2,
      settings: [
        { name: "enable_blob_storage_log", path: "/enable-blob-storage-log#enable_blob_storage_log", default: "1" },
        { name: "enable_blob_storage_log_for_read_operations", path: "/enable-blob-storage-log#enable_blob_storage_log_for_read_operations", default: "0" }
      ],
      children: []
    },
    {
      label: "enable_filesystem_*",
      count: 4,
      settings: [
        { name: "enable_filesystem_cache", path: "/enable-filesystem#enable_filesystem_cache", default: "1" },
        { name: "enable_filesystem_cache_log", path: "/enable-filesystem#enable_filesystem_cache_log", default: "0" },
        { name: "enable_filesystem_cache_on_write_operations", path: "/enable-filesystem#enable_filesystem_cache_on_write_operations", default: "0" },
        { name: "enable_filesystem_read_prefetches_log", path: "/enable-filesystem#enable_filesystem_read_prefetches_log", default: "0" }
      ],
      children: []
    },
    {
      label: "enable_join_*",
      count: 6,
      settings: [
        { name: "enable_join_fixed_hash_table_conversion", path: "/enable-join#enable_join_fixed_hash_table_conversion", default: "1" },
        { name: "enable_join_key_only_hash_tables", path: "/enable-join#enable_join_key_only_hash_tables", default: "1" },
        { name: "enable_join_runtime_filters", path: "/enable-join#enable_join_runtime_filters", default: "1" },
        { name: "enable_join_runtime_filters_index_analysis", path: "/enable-join#enable_join_runtime_filters_index_analysis", default: "1" },
        { name: "enable_join_seal_gated_reading", path: "/enable-join#enable_join_seal_gated_reading", default: "0" },
        { name: "enable_join_transitive_predicates", path: "/enable-join#enable_join_transitive_predicates", default: "1" }
      ],
      children: []
    },
    {
      label: "enable_lightweight_*",
      count: 2,
      settings: [
        { name: "enable_lightweight_delete", path: "/enable-lightweight#enable_lightweight_delete", default: "1" },
        { name: "enable_lightweight_update", path: "/enable-lightweight#enable_lightweight_update", default: "1" }
      ],
      children: []
    },
    {
      label: "enable_optimize_predicate_expression_*",
      count: 1,
      settings: [
        { name: "enable_optimize_predicate_expression_to_final_subquery", path: "/enable-optimize-predicate-expression#enable_optimize_predicate_expression_to_final_subquery", default: "1" }
      ],
      children: []
    },
    {
      label: "enable_parallel_*",
      count: 3,
      settings: [
        { name: "enable_parallel_blocks_marshalling", path: "/enable-parallel#enable_parallel_blocks_marshalling", default: "1" },
        { name: "enable_parallel_single_level_merge", path: "/enable-parallel#enable_parallel_single_level_merge", default: "1" },
        { name: "enable_parallel_single_level_merge_by_index", path: "/enable-parallel#enable_parallel_single_level_merge_by_index", default: "1" }
      ],
      children: []
    },
    {
      label: "enable_positional_arguments_*",
      count: 2,
      settings: [
        { name: "enable_positional_arguments", path: "/enable-positional-arguments#enable_positional_arguments", default: "1" },
        { name: "enable_positional_arguments_for_projections", path: "/enable-positional-arguments#enable_positional_arguments_for_projections", default: "0" }
      ],
      children: []
    },
    {
      label: "enable_software_*",
      count: 2,
      settings: [
        { name: "enable_software_prefetch_in_aggregation", path: "/enable-software#enable_software_prefetch_in_aggregation", default: "1" },
        { name: "enable_software_prefetch_in_join", path: "/enable-software#enable_software_prefetch_in_join", default: "1" }
      ],
      children: []
    },
    {
      label: "engine_file_*",
      count: 4,
      settings: [
        { name: "engine_file_allow_create_multiple_files", path: "/engine-file#engine_file_allow_create_multiple_files", default: "0" },
        { name: "engine_file_empty_if_not_exists", path: "/engine-file#engine_file_empty_if_not_exists", default: "0" },
        { name: "engine_file_skip_empty_files", path: "/engine-file#engine_file_skip_empty_files", default: "0" },
        { name: "engine_file_truncate_on_insert", path: "/engine-file#engine_file_truncate_on_insert", default: "0" }
      ],
      children: []
    },
    {
      label: "external_storage_*",
      count: 5,
      settings: [
        { name: "external_storage_connect_timeout_sec", path: "/external-storage#external_storage_connect_timeout_sec", default: "10" },
        { name: "external_storage_max_read_bytes", path: "/external-storage#external_storage_max_read_bytes", default: "0" },
        { name: "external_storage_max_read_rows", path: "/external-storage#external_storage_max_read_rows", default: "0" },
        { name: "external_storage_push_down_limit", path: "/external-storage#external_storage_push_down_limit", default: "1" },
        { name: "external_storage_rw_timeout_sec", path: "/external-storage#external_storage_rw_timeout_sec", default: "300" }
      ],
      children: []
    },
    {
      label: "external_table_*",
      count: 2,
      settings: [
        { name: "external_table_functions_use_nulls", path: "/external-table#external_table_functions_use_nulls", default: "1" },
        { name: "external_table_strict_query", path: "/external-table#external_table_strict_query", default: "0" }
      ],
      children: []
    },
    {
      label: "filesystem_cache_*",
      count: 10,
      settings: [
        { name: "filesystem_cache_allow_background_download", path: "/filesystem-cache#filesystem_cache_allow_background_download", default: "1" },
        { name: "filesystem_cache_boundary_alignment", path: "/filesystem-cache#filesystem_cache_boundary_alignment", default: "0" },
        { name: "filesystem_cache_enable_background_download_during_fetch", path: "/filesystem-cache#filesystem_cache_enable_background_download_during_fetch", default: "1" },
        {
          name: "filesystem_cache_enable_background_download_for_metadata_files_in_packed_storage",
          path: "/filesystem-cache#filesystem_cache_enable_background_download_for_metadata_files_in_packed_storage",
          default: "1"
        },
        { name: "filesystem_cache_name", path: "/filesystem-cache#filesystem_cache_name", default: '""' },
        { name: "filesystem_cache_prefer_bigger_buffer_size", path: "/filesystem-cache#filesystem_cache_prefer_bigger_buffer_size", default: "1" },
        { name: "filesystem_cache_reserve_space_wait_lock_timeout_milliseconds", path: "/filesystem-cache#filesystem_cache_reserve_space_wait_lock_timeout_milliseconds", default: "1000" },
        { name: "filesystem_cache_segments_batch_size", path: "/filesystem-cache#filesystem_cache_segments_batch_size", default: "20" },
        { name: "filesystem_cache_verbose_logging", path: "/filesystem-cache#filesystem_cache_verbose_logging", default: "0" },
        { name: "filesystem_cache_wait_for_concurrent_download_timeout_milliseconds", path: "/filesystem-cache#filesystem_cache_wait_for_concurrent_download_timeout_milliseconds", default: "1000" }
      ],
      children: []
    },
    {
      label: "filesystem_prefetch_*",
      count: 3,
      settings: [
        { name: "filesystem_prefetch_max_memory_usage", path: "/filesystem-prefetch#filesystem_prefetch_max_memory_usage", default: "1073741824" },
        { name: "filesystem_prefetch_step_bytes", path: "/filesystem-prefetch#filesystem_prefetch_step_bytes", default: "0" },
        { name: "filesystem_prefetch_step_marks", path: "/filesystem-prefetch#filesystem_prefetch_step_marks", default: "0" }
      ],
      children: []
    },
    {
      label: "force_*",
      count: 13,
      settings: [
        { name: "force_aggregate_partitions_independently", path: "/force#force_aggregate_partitions_independently", default: "0" },
        { name: "force_aggregation_in_order", path: "/force#force_aggregation_in_order", default: "0" },
        { name: "force_creating_set_partitions_independently", path: "/force#force_creating_set_partitions_independently", default: "0" },
        { name: "force_data_skipping_indexes", path: "/force#force_data_skipping_indexes", default: '""' },
        { name: "force_distinct_partitions_independently", path: "/force#force_distinct_partitions_independently", default: "0" },
        { name: "force_grouping_standard_compatibility", path: "/force#force_grouping_standard_compatibility", default: "1" },
        { name: "force_index_by_date", path: "/force#force_index_by_date", default: "0" },
        { name: "force_primary_key", path: "/force#force_primary_key", default: "0" },
        { name: "force_primary_key_reverse_order", path: "/force#force_primary_key_reverse_order", default: "0" },
        { name: "force_read_through_distributed_cache", path: "/force#force_read_through_distributed_cache", default: "auto" },
        { name: "force_remove_data_recursively_on_drop", path: "/force#force_remove_data_recursively_on_drop", default: "0" },
        { name: "force_window_partitions_independently", path: "/force#force_window_partitions_independently", default: "0" },
        { name: "force_write_through_distributed_cache", path: "/force#force_write_through_distributed_cache", default: "auto" }
      ],
      children: []
    },
    {
      label: "force_optimize_*",
      count: 4,
      settings: [
        { name: "force_optimize_projection", path: "/force-optimize#force_optimize_projection", default: "0" },
        { name: "force_optimize_projection_name", path: "/force-optimize#force_optimize_projection_name", default: '""' },
        { name: "force_optimize_skip_unused_shards", path: "/force-optimize#force_optimize_skip_unused_shards", default: "0" },
        { name: "force_optimize_skip_unused_shards_nesting", path: "/force-optimize#force_optimize_skip_unused_shards_nesting", default: "0" }
      ],
      children: []
    },
    {
      label: "formatdatetime_*",
      count: 3,
      settings: [
        { name: "formatdatetime_e_with_space_padding", path: "/formatdatetime#formatdatetime_e_with_space_padding", default: "0" },
        { name: "formatdatetime_format_without_leading_zeros", path: "/formatdatetime#formatdatetime_format_without_leading_zeros", default: "0" },
        { name: "formatdatetime_parsedatetime_m_is_month_name", path: "/formatdatetime#formatdatetime_parsedatetime_m_is_month_name", default: "1" }
      ],
      children: []
    },
    {
      label: "formatdatetime_f_*",
      count: 2,
      settings: [
        { name: "formatdatetime_f_prints_scale_number_of_digits", path: "/formatdatetime-f#formatdatetime_f_prints_scale_number_of_digits", default: "0" },
        { name: "formatdatetime_f_prints_single_zero", path: "/formatdatetime-f#formatdatetime_f_prints_single_zero", default: "0" }
      ],
      children: []
    },
    {
      label: "function_*",
      count: 7,
      settings: [
        { name: "function_base58_max_input_size", path: "/function#function_base58_max_input_size", default: "10000" },
        { name: "function_concat_appends_elements_to_arrays_and_tuples", path: "/function#function_concat_appends_elements_to_arrays_and_tuples", default: "1" },
        { name: "function_date_trunc_return_type_behavior", path: "/function#function_date_trunc_return_type_behavior", default: "0" },
        { name: "function_locate_has_mysql_compatible_argument_order", path: "/function#function_locate_has_mysql_compatible_argument_order", default: "1" },
        { name: "function_range_max_elements_in_block", path: "/function#function_range_max_elements_in_block", default: "500000000" },
        { name: "function_sleep_max_microseconds_per_block", path: "/function#function_sleep_max_microseconds_per_block", default: "3000000" },
        { name: "function_visible_width_behavior", path: "/function#function_visible_width_behavior", default: "1" }
      ],
      children: []
    },
    {
      label: "function_json_*",
      count: 2,
      settings: [
        { name: "function_json_value_return_type_allow_complex", path: "/function-json#function_json_value_return_type_allow_complex", default: "0" },
        { name: "function_json_value_return_type_allow_nullable", path: "/function-json#function_json_value_return_type_allow_nullable", default: "0" }
      ],
      children: []
    },
    {
      label: "gpu_aggregation_*",
      count: 3,
      settings: [
        { name: "gpu_aggregation_batch_bytes", path: "/gpu-aggregation#gpu_aggregation_batch_bytes", default: "268435456" },
        { name: "gpu_aggregation_hash_table", path: "/gpu-aggregation#gpu_aggregation_hash_table", default: "1" },
        { name: "gpu_aggregation_readers", path: "/gpu-aggregation#gpu_aggregation_readers", default: "0" }
      ],
      children: []
    },
    {
      label: "grace_hash_*",
      count: 2,
      settings: [
        { name: "grace_hash_join_initial_buckets", path: "/grace-hash#grace_hash_join_initial_buckets", default: "1" },
        { name: "grace_hash_join_max_buckets", path: "/grace-hash#grace_hash_join_max_buckets", default: "1024" }
      ],
      children: []
    },
    {
      label: "group_by_*",
      count: 7,
      settings: [
        { name: "group_by_overflow_mode", path: "/group-by#group_by_overflow_mode", default: "throw" },
        { name: "group_by_top_k_optimization_observation_rows", path: "/group-by#group_by_top_k_optimization_observation_rows", default: "65536" },
        { name: "group_by_top_k_optimization_shared_boundary", path: "/group-by#group_by_top_k_optimization_shared_boundary", default: "1" },
        { name: "group_by_two_level_threshold", path: "/group-by#group_by_two_level_threshold", default: "100000" },
        { name: "group_by_two_level_threshold_bytes", path: "/group-by#group_by_two_level_threshold_bytes", default: "50000000" },
        { name: "group_by_unwrap_nested_tuples", path: "/group-by#group_by_unwrap_nested_tuples", default: "1" },
        { name: "group_by_use_nulls", path: "/group-by#group_by_use_nulls", default: "0" }
      ],
      children: []
    },
    {
      label: "hdfs_*",
      count: 7,
      settings: [
        { name: "hdfs_create_new_file_on_insert", path: "/hdfs#hdfs_create_new_file_on_insert", default: "0" },
        { name: "hdfs_ignore_file_doesnt_exist", path: "/hdfs#hdfs_ignore_file_doesnt_exist", default: "0" },
        { name: "hdfs_replication", path: "/hdfs#hdfs_replication", default: "0" },
        { name: "hdfs_skip_empty_files", path: "/hdfs#hdfs_skip_empty_files", default: "0" },
        { name: "hdfs_skip_hidden_files", path: "/hdfs#hdfs_skip_hidden_files", default: "0" },
        { name: "hdfs_throw_on_zero_files_match", path: "/hdfs#hdfs_throw_on_zero_files_match", default: "0" },
        { name: "hdfs_truncate_on_insert", path: "/hdfs#hdfs_truncate_on_insert", default: "0" }
      ],
      children: []
    },
    {
      label: "http_*",
      count: 15,
      settings: [
        { name: "http_allow_database_as_path", path: "/http#http_allow_database_as_path", default: "1" },
        { name: "http_allow_filters_as_path", path: "/http#http_allow_filters_as_path", default: "1" },
        { name: "http_allow_filters_as_unrecognized_url_parameters", path: "/http#http_allow_filters_as_unrecognized_url_parameters", default: "0" },
        { name: "http_allow_table_as_file", path: "/http#http_allow_table_as_file", default: "1" },
        { name: "http_connection_timeout", path: "/http#http_connection_timeout", default: "1" },
        { name: "http_make_head_request", path: "/http#http_make_head_request", default: "1" },
        { name: "http_native_compression_disable_checksumming_on_decompress", path: "/http#http_native_compression_disable_checksumming_on_decompress", default: "0" },
        { name: "http_put_create_table_with_inferred_schema_if_not_exists", path: "/http#http_put_create_table_with_inferred_schema_if_not_exists", default: "0" },
        { name: "http_receive_timeout", path: "/http#http_receive_timeout", default: "30" },
        { name: "http_send_timeout", path: "/http#http_send_timeout", default: "30" },
        { name: "http_skip_not_found_url_for_globs", path: "/http#http_skip_not_found_url_for_globs", default: "1" },
        { name: "http_wait_end_of_query", path: "/http#http_wait_end_of_query", default: "0" },
        { name: "http_write_exception_in_output_format", path: "/http#http_write_exception_in_output_format", default: "0" },
        { name: "http_x_clickhouse_format_overrides_output_format", path: "/http#http_x_clickhouse_format_overrides_output_format", default: "1" },
        { name: "http_zlib_compression_level", path: "/http#http_zlib_compression_level", default: "3" }
      ],
      children: []
    },
    {
      label: "http_headers_*",
      count: 2,
      settings: [
        { name: "http_headers_progress_interval_ms", path: "/http-headers#http_headers_progress_interval_ms", default: "100" },
        { name: "http_headers_read_timeout", path: "/http-headers#http_headers_read_timeout", default: "30" }
      ],
      children: []
    },
    {
      label: "http_max_*",
      count: 8,
      settings: [
        { name: "http_max_field_name_size", path: "/http-max#http_max_field_name_size", default: "4096" },
        { name: "http_max_field_value_size", path: "/http-max#http_max_field_value_size", default: "131072" },
        { name: "http_max_fields", path: "/http-max#http_max_fields", default: "1000" },
        { name: "http_max_multipart_form_data_size", path: "/http-max#http_max_multipart_form_data_size", default: "1073741824" },
        { name: "http_max_request_header_size", path: "/http-max#http_max_request_header_size", default: "10485760" },
        { name: "http_max_request_param_data_size", path: "/http-max#http_max_request_param_data_size", default: "10485760" },
        { name: "http_max_tries", path: "/http-max#http_max_tries", default: "10" },
        { name: "http_max_uri_size", path: "/http-max#http_max_uri_size", default: "1048576" }
      ],
      children: []
    },
    {
      label: "http_response_*",
      count: 2,
      settings: [
        { name: "http_response_buffer_size", path: "/http-response#http_response_buffer_size", default: "0" },
        { name: "http_response_headers", path: "/http-response#http_response_headers", default: "{}" }
      ],
      children: []
    },
    {
      label: "http_retry_*",
      count: 2,
      settings: [
        { name: "http_retry_initial_backoff_ms", path: "/http-retry#http_retry_initial_backoff_ms", default: "100" },
        { name: "http_retry_max_backoff_ms", path: "/http-retry#http_retry_max_backoff_ms", default: "10000" }
      ],
      children: []
    },
    {
      label: "iceberg_*",
      count: 10,
      settings: [
        { name: "iceberg_delete_data_on_drop", path: "/iceberg#iceberg_delete_data_on_drop", default: "0" },
        { name: "iceberg_list_only_v_prefixed_metadata_files", path: "/iceberg#iceberg_list_only_v_prefixed_metadata_files", default: "0" },
        { name: "iceberg_manifest_min_count_to_compact", path: "/iceberg#iceberg_manifest_min_count_to_compact", default: "100" },
        { name: "iceberg_max_number_datafiles_to_compact", path: "/iceberg#iceberg_max_number_datafiles_to_compact", default: "100" },
        { name: "iceberg_orphan_files_min_retention_seconds", path: "/iceberg#iceberg_orphan_files_min_retention_seconds", default: "86400" },
        { name: "iceberg_orphan_files_older_than_seconds", path: "/iceberg#iceberg_orphan_files_older_than_seconds", default: "259200" },
        { name: "iceberg_snapshot_id", path: "/iceberg#iceberg_snapshot_id", default: "0" },
        { name: "iceberg_timestamp_ms", path: "/iceberg#iceberg_timestamp_ms", default: "0" },
        { name: "iceberg_tolerate_conflicting_manifest_schemas", path: "/iceberg#iceberg_tolerate_conflicting_manifest_schemas", default: "1" },
        { name: "iceberg_write_table_statistics_ndv", path: "/iceberg#iceberg_write_table_statistics_ndv", default: "0" }
      ],
      children: []
    },
    {
      label: "iceberg_compaction_*",
      count: 4,
      settings: [
        { name: "iceberg_compaction_data_cleanup", path: "/iceberg-compaction#iceberg_compaction_data_cleanup", default: "10800" },
        { name: "iceberg_compaction_delay_bias", path: "/iceberg-compaction#iceberg_compaction_delay_bias", default: "10800" },
        { name: "iceberg_compaction_max_bytes_to_merge", path: "/iceberg-compaction#iceberg_compaction_max_bytes_to_merge", default: "161061273600" },
        { name: "iceberg_compaction_max_rows_to_merge", path: "/iceberg-compaction#iceberg_compaction_max_rows_to_merge", default: "18446744073709551615" }
      ],
      children: []
    },
    {
      label: "iceberg_data_*",
      count: 1,
      settings: [{ name: "iceberg_data_file_size_lower_threshold_compaction", path: "/iceberg-data#iceberg_data_file_size_lower_threshold_compaction", default: "402653184" }],
      children: []
    },
    {
      label: "iceberg_expire_*",
      count: 3,
      settings: [
        { name: "iceberg_expire_default_max_ref_age_ms", path: "/iceberg-expire#iceberg_expire_default_max_ref_age_ms", default: "9223372036854775807" },
        { name: "iceberg_expire_default_max_snapshot_age_ms", path: "/iceberg-expire#iceberg_expire_default_max_snapshot_age_ms", default: "432000000" },
        { name: "iceberg_expire_default_min_snapshots_to_keep", path: "/iceberg-expire#iceberg_expire_default_min_snapshots_to_keep", default: "1" }
      ],
      children: []
    },
    {
      label: "iceberg_insert_*",
      count: 12,
      settings: [
        { name: "iceberg_insert_commit_retry_initial_backoff_ms", path: "/iceberg-insert#iceberg_insert_commit_retry_initial_backoff_ms", default: "10" },
        { name: "iceberg_insert_commit_retry_max_backoff_ms", path: "/iceberg-insert#iceberg_insert_commit_retry_max_backoff_ms", default: "5000" },
        { name: "iceberg_insert_manifest_min_count_to_merge", path: "/iceberg-insert#iceberg_insert_manifest_min_count_to_merge", default: "20" },
        { name: "iceberg_insert_manifest_target_size_bytes", path: "/iceberg-insert#iceberg_insert_manifest_target_size_bytes", default: "8388608" },
        { name: "iceberg_insert_max_bytes_in_data_file", path: "/iceberg-insert#iceberg_insert_max_bytes_in_data_file", default: "536870912" },
        { name: "iceberg_insert_max_data_files_in_upload", path: "/iceberg-insert#iceberg_insert_max_data_files_in_upload", default: "8" },
        { name: "iceberg_insert_max_partitions", path: "/iceberg-insert#iceberg_insert_max_partitions", default: "100" },
        { name: "iceberg_insert_max_rows_in_data_file", path: "/iceberg-insert#iceberg_insert_max_rows_in_data_file", default: "100000000000" },
        { name: "iceberg_insert_max_sort_buffer_bytes", path: "/iceberg-insert#iceberg_insert_max_sort_buffer_bytes", default: "1073741824" },
        { name: "iceberg_insert_merge_manifests", path: "/iceberg-insert#iceberg_insert_merge_manifests", default: "1" },
        { name: "iceberg_insert_single_manifest_for_all_partitions", path: "/iceberg-insert#iceberg_insert_single_manifest_for_all_partitions", default: "0" },
        { name: "iceberg_insert_snapshot_interval_minutes", path: "/iceberg-insert#iceberg_insert_snapshot_interval_minutes", default: "0" }
      ],
      children: []
    },
    {
      label: "iceberg_metadata_*",
      count: 4,
      settings: [
        { name: "iceberg_metadata_compression_method", path: "/iceberg-metadata#iceberg_metadata_compression_method", default: '""' },
        { name: "iceberg_metadata_log_level", path: "/iceberg-metadata#iceberg_metadata_log_level", default: "none" },
        { name: "iceberg_metadata_previous_versions_max", path: "/iceberg-metadata#iceberg_metadata_previous_versions_max", default: "100" },
        { name: "iceberg_metadata_staleness_ms", path: "/iceberg-metadata#iceberg_metadata_staleness_ms", default: "0" }
      ],
      children: []
    },
    {
      label: "ignore_*",
      count: 5,
      settings: [
        { name: "ignore_cold_parts_seconds", path: "/ignore#ignore_cold_parts_seconds", default: "0" },
        { name: "ignore_data_skipping_indexes", path: "/ignore#ignore_data_skipping_indexes", default: '""' },
        { name: "ignore_drop_queries_probability", path: "/ignore#ignore_drop_queries_probability", default: "0" },
        { name: "ignore_format_null_for_explain", path: "/ignore#ignore_format_null_for_explain", default: "1" },
        { name: "ignore_materialized_views_with_dropped_target_table", path: "/ignore#ignore_materialized_views_with_dropped_target_table", default: "0" }
      ],
      children: []
    },
    {
      label: "ignore_on_*",
      count: 5,
      settings: [
        { name: "ignore_on_cluster_for_replicated_access_entities_queries", path: "/ignore-on#ignore_on_cluster_for_replicated_access_entities_queries", default: "0" },
        { name: "ignore_on_cluster_for_replicated_database", path: "/ignore-on#ignore_on_cluster_for_replicated_database", default: "0" },
        { name: "ignore_on_cluster_for_replicated_handler_queries", path: "/ignore-on#ignore_on_cluster_for_replicated_handler_queries", default: "0" },
        { name: "ignore_on_cluster_for_replicated_named_collections_queries", path: "/ignore-on#ignore_on_cluster_for_replicated_named_collections_queries", default: "0" },
        { name: "ignore_on_cluster_for_replicated_udf_queries", path: "/ignore-on#ignore_on_cluster_for_replicated_udf_queries", default: "0" }
      ],
      children: []
    },
    {
      label: "implicit_*",
      count: 4,
      settings: [
        { name: "implicit_merge_of_aggregate_function_states", path: "/implicit#implicit_merge_of_aggregate_function_states", default: "1" },
        { name: "implicit_select", path: "/implicit#implicit_select", default: "0" },
        { name: "implicit_table_at_top_level", path: "/implicit#implicit_table_at_top_level", default: '""' },
        { name: "implicit_transaction", path: "/implicit#implicit_transaction", default: "0" }
      ],
      children: []
    },
    {
      label: "insert_*",
      count: 6,
      settings: [
        { name: "insert_allow_materialized_columns", path: "/insert#insert_allow_materialized_columns", default: "0" },
        { name: "insert_deduplicate", path: "/insert#insert_deduplicate", default: "1" },
        { name: "insert_deduplication_token", path: "/insert#insert_deduplication_token", default: '""' },
        { name: "insert_null_as_default", path: "/insert#insert_null_as_default", default: "1" },
        { name: "insert_shard_id", path: "/insert#insert_shard_id", default: "0" },
        { name: "insert_squashing_max_memory_ratio", path: "/insert#insert_squashing_max_memory_ratio", default: "0.1125" }
      ],
      children: []
    },
    {
      label: "insert_keeper_*",
      count: 5,
      settings: [
        { name: "insert_keeper_fault_injection_probability", path: "/insert-keeper#insert_keeper_fault_injection_probability", default: "0" },
        { name: "insert_keeper_fault_injection_seed", path: "/insert-keeper#insert_keeper_fault_injection_seed", default: "0" },
        { name: "insert_keeper_max_retries", path: "/insert-keeper#insert_keeper_max_retries", default: "20" },
        { name: "insert_keeper_retry_initial_backoff_ms", path: "/insert-keeper#insert_keeper_retry_initial_backoff_ms", default: "100" },
        { name: "insert_keeper_retry_max_backoff_ms", path: "/insert-keeper#insert_keeper_retry_max_backoff_ms", default: "10000" }
      ],
      children: []
    },
    {
      label: "insert_quorum_*",
      count: 3,
      settings: [
        { name: "insert_quorum", path: "/insert-quorum#insert_quorum", default: "0" },
        { name: "insert_quorum_parallel", path: "/insert-quorum#insert_quorum_parallel", default: "1" },
        { name: "insert_quorum_timeout", path: "/insert-quorum#insert_quorum_timeout", default: "600000" }
      ],
      children: []
    },
    {
      label: "jemalloc_*",
      count: 2,
      settings: [
        { name: "jemalloc_collect_profile_samples_in_trace_log", path: "/jemalloc#jemalloc_collect_profile_samples_in_trace_log", default: "0" },
        { name: "jemalloc_enable_profiler", path: "/jemalloc#jemalloc_enable_profiler", default: "0" }
      ],
      children: []
    },
    {
      label: "jemalloc_profile_*",
      count: 3,
      settings: [
        { name: "jemalloc_profile_text_collapsed_use_count", path: "/jemalloc-profile#jemalloc_profile_text_collapsed_use_count", default: "0" },
        { name: "jemalloc_profile_text_output_format", path: "/jemalloc-profile#jemalloc_profile_text_output_format", default: "collapsed" },
        { name: "jemalloc_profile_text_symbolize_with_inline", path: "/jemalloc-profile#jemalloc_profile_text_symbolize_with_inline", default: "1" }
      ],
      children: []
    },
    {
      label: "join_*",
      count: 7,
      settings: [
        { name: "join_algorithm", path: "/join#join_algorithm", default: "direct,hash,inequality" },
        { name: "join_any_take_last_row", path: "/join#join_any_take_last_row", default: "0" },
        { name: "join_default_strictness", path: "/join#join_default_strictness", default: "ALL" },
        { name: "join_on_disk_max_files_to_merge", path: "/join#join_on_disk_max_files_to_merge", default: "64" },
        { name: "join_output_by_rowlist_perkey_rows_threshold", path: "/join#join_output_by_rowlist_perkey_rows_threshold", default: "5" },
        { name: "join_overflow_mode", path: "/join#join_overflow_mode", default: "throw" },
        { name: "join_use_nulls", path: "/join#join_use_nulls", default: "0" }
      ],
      children: []
    },
    {
      label: "join_runtime_*",
      count: 9,
      settings: [
        { name: "join_runtime_bloom_filter_bytes", path: "/join-runtime#join_runtime_bloom_filter_bytes", default: "524288" },
        { name: "join_runtime_bloom_filter_hash_functions", path: "/join-runtime#join_runtime_bloom_filter_hash_functions", default: "3" },
        { name: "join_runtime_bloom_filter_max_ratio_of_set_bits", path: "/join-runtime#join_runtime_bloom_filter_max_ratio_of_set_bits", default: "0.7" },
        { name: "join_runtime_filter_blocks_to_skip_before_reenabling", path: "/join-runtime#join_runtime_filter_blocks_to_skip_before_reenabling", default: "30" },
        { name: "join_runtime_filter_exact_values_limit", path: "/join-runtime#join_runtime_filter_exact_values_limit", default: "10000" },
        { name: "join_runtime_filter_from_fixed_hash_table", path: "/join-runtime#join_runtime_filter_from_fixed_hash_table", default: "1" },
        { name: "join_runtime_filter_min_probe_rows", path: "/join-runtime#join_runtime_filter_min_probe_rows", default: "1000" },
        { name: "join_runtime_filter_pass_ratio_threshold_for_disabling", path: "/join-runtime#join_runtime_filter_pass_ratio_threshold_for_disabling", default: "0.7" },
        { name: "join_runtime_filter_size_from_hash_table_stats", path: "/join-runtime#join_runtime_filter_size_from_hash_table_stats", default: "1" }
      ],
      children: []
    },
    {
      label: "join_to_*",
      count: 2,
      settings: [
        { name: "join_to_sort_maximum_table_rows", path: "/join-to#join_to_sort_maximum_table_rows", default: "10000" },
        { name: "join_to_sort_minimum_perkey_rows", path: "/join-to#join_to_sort_minimum_perkey_rows", default: "40" }
      ],
      children: []
    },
    {
      label: "joined_*",
      count: 2,
      settings: [
        { name: "joined_block_split_single_row", path: "/joined#joined_block_split_single_row", default: "0" },
        { name: "joined_subquery_requires_alias", path: "/joined#joined_subquery_requires_alias", default: "1" }
      ],
      children: []
    },
    {
      label: "kafka_*",
      count: 2,
      settings: [
        { name: "kafka_disable_num_consumers_limit", path: "/kafka#kafka_disable_num_consumers_limit", default: "0" },
        { name: "kafka_max_wait_ms", path: "/kafka#kafka_max_wait_ms", default: "5000" }
      ],
      children: []
    },
    {
      label: "keeper_*",
      count: 2,
      settings: [
        { name: "keeper_map_strict_mode", path: "/keeper#keeper_map_strict_mode", default: "0" },
        { name: "keeper_max_retries", path: "/keeper#keeper_max_retries", default: "10" }
      ],
      children: []
    },
    {
      label: "keeper_retry_*",
      count: 2,
      settings: [
        { name: "keeper_retry_initial_backoff_ms", path: "/keeper-retry#keeper_retry_initial_backoff_ms", default: "100" },
        { name: "keeper_retry_max_backoff_ms", path: "/keeper-retry#keeper_retry_max_backoff_ms", default: "5000" }
      ],
      children: []
    },
    {
      label: "lightweight_*",
      count: 2,
      settings: [
        { name: "lightweight_delete_mode", path: "/lightweight#lightweight_delete_mode", default: "alter_update" },
        { name: "lightweight_deletes_sync", path: "/lightweight#lightweight_deletes_sync", default: "2" }
      ],
      children: []
    },
    {
      label: "load_balancing_*",
      count: 2,
      settings: [
        { name: "load_balancing", path: "/load-balancing#load_balancing", default: "random" },
        { name: "load_balancing_first_offset", path: "/load-balancing#load_balancing_first_offset", default: "0" }
      ],
      children: []
    },
    {
      label: "local_filesystem_*",
      count: 2,
      settings: [
        { name: "local_filesystem_read_method", path: "/local-filesystem#local_filesystem_read_method", default: "pread_threadpool" },
        { name: "local_filesystem_read_prefetch", path: "/local-filesystem#local_filesystem_read_prefetch", default: "0" }
      ],
      children: []
    },
    {
      label: "log_*",
      count: 4,
      settings: [
        { name: "log_comment", path: "/log#log_comment", default: '""' },
        { name: "log_formatted_queries", path: "/log#log_formatted_queries", default: "0" },
        { name: "log_processors_profiles", path: "/log#log_processors_profiles", default: "1" },
        { name: "log_profile_events", path: "/log#log_profile_events", default: "1" }
      ],
      children: []
    },
    {
      label: "log_queries_*",
      count: 5,
      settings: [
        { name: "log_queries", path: "/log-queries#log_queries", default: "1" },
        { name: "log_queries_cut_to_length", path: "/log-queries#log_queries_cut_to_length", default: "100000" },
        { name: "log_queries_min_query_duration_ms", path: "/log-queries#log_queries_min_query_duration_ms", default: "0" },
        { name: "log_queries_min_type", path: "/log-queries#log_queries_min_type", default: "QUERY_START" },
        { name: "log_queries_probability", path: "/log-queries#log_queries_probability", default: "1" }
      ],
      children: []
    },
    {
      label: "log_query_*",
      count: 8,
      settings: [
        { name: "log_query_plans", path: "/log-query#log_query_plans", default: "0" },
        { name: "log_query_plans_join_matches", path: "/log-query#log_query_plans_join_matches", default: "0" },
        { name: "log_query_plans_max_size", path: "/log-query#log_query_plans_max_size", default: "1048576" },
        { name: "log_query_plans_probability", path: "/log-query#log_query_plans_probability", default: "1" },
        { name: "log_query_plans_time", path: "/log-query#log_query_plans_time", default: "0" },
        { name: "log_query_settings", path: "/log-query#log_query_settings", default: "1" },
        { name: "log_query_threads", path: "/log-query#log_query_threads", default: "0" },
        { name: "log_query_views", path: "/log-query#log_query_views", default: "1" }
      ],
      children: []
    },
    {
      label: "logsql_*",
      count: 4,
      settings: [
        { name: "logsql_database", path: "/logsql#logsql_database", default: '""' },
        { name: "logsql_message_column", path: "/logsql#logsql_message_column", default: "_msg" },
        { name: "logsql_table", path: "/logsql#logsql_table", default: '""' },
        { name: "logsql_time_column", path: "/logsql#logsql_time_column", default: "_time" }
      ],
      children: []
    },
    {
      label: "low_cardinality_*",
      count: 3,
      settings: [
        { name: "low_cardinality_allow_in_native_format", path: "/low-cardinality#low_cardinality_allow_in_native_format", default: "1" },
        { name: "low_cardinality_max_dictionary_size", path: "/low-cardinality#low_cardinality_max_dictionary_size", default: "8192" },
        { name: "low_cardinality_use_single_dictionary_for_part", path: "/low-cardinality#low_cardinality_use_single_dictionary_for_part", default: "0" }
      ],
      children: []
    },
    {
      label: "materialize_*",
      count: 2,
      settings: [
        { name: "materialize_skip_indexes_on_insert", path: "/materialize#materialize_skip_indexes_on_insert", default: "1" },
        { name: "materialize_ttl_after_modify", path: "/materialize#materialize_ttl_after_modify", default: "1" }
      ],
      children: []
    },
    {
      label: "materialize_statistics_on_insert_*",
      count: 2,
      settings: [
        { name: "materialize_statistics_on_insert", path: "/materialize-statistics-on-insert#materialize_statistics_on_insert", default: "1" },
        { name: "materialize_statistics_on_insert_max_table_size", path: "/materialize-statistics-on-insert#materialize_statistics_on_insert_max_table_size", default: "26843545600" }
      ],
      children: []
    },
    {
      label: "materialized_views_*",
      count: 3,
      settings: [
        { name: "materialized_views_ignore_errors", path: "/materialized-views#materialized_views_ignore_errors", default: "0" },
        { name: "materialized_views_populate_atomically", path: "/materialized-views#materialized_views_populate_atomically", default: "1" },
        { name: "materialized_views_squash_parallel_inserts", path: "/materialized-views#materialized_views_squash_parallel_inserts", default: "1" }
      ],
      children: []
    },
    {
      label: "max_*",
      count: 30,
      settings: [
        { name: "max_analyze_depth", path: "/max#max_analyze_depth", default: "5000" },
        { name: "max_autoincrement_series", path: "/max#max_autoincrement_series", default: "1000" },
        { name: "max_backup_bandwidth", path: "/max#max_backup_bandwidth", default: "0" },
        { name: "max_block_size", path: "/max#max_block_size", default: "65409" },
        { name: "max_columns_to_read", path: "/max#max_columns_to_read", default: "0" },
        { name: "max_compress_block_size", path: "/max#max_compress_block_size", default: "1048576" },
        { name: "max_consume_snapshots", path: "/max#max_consume_snapshots", default: "0" },
        { name: "max_estimated_execution_time", path: "/max#max_estimated_execution_time", default: "0" },
        { name: "max_expanded_ast_elements", path: "/max#max_expanded_ast_elements", default: "500000" },
        { name: "max_external_merge_fan_in", path: "/max#max_external_merge_fan_in", default: "64" },
        { name: "max_fetch_partition_retries_count", path: "/max#max_fetch_partition_retries_count", default: "5" },
        { name: "max_final_threads", path: "/max#max_final_threads", default: "auto(N)" },
        { name: "max_generic_compression_threads", path: "/max#max_generic_compression_threads", default: "auto(N)" },
        { name: "max_http_get_redirects", path: "/max#max_http_get_redirects", default: "0" },
        { name: "max_limit_for_vector_search_queries", path: "/max#max_limit_for_vector_search_queries", default: "1000" },
        { name: "max_os_cpu_wait_time_ratio_to_throw", path: "/max#max_os_cpu_wait_time_ratio_to_throw", default: "0" },
        { name: "max_parallel_replicas", path: "/max#max_parallel_replicas", default: "1000" },
        { name: "max_parsing_threads", path: "/max#max_parsing_threads", default: "auto(N)" },
        { name: "max_partition_size_to_drop", path: "/max#max_partition_size_to_drop", default: "50000000000" },
        { name: "max_parts_to_move", path: "/max#max_parts_to_move", default: "1000" },
        { name: "max_projection_rows_to_use_projection_index", path: "/max#max_projection_rows_to_use_projection_index", default: "1000000" },
        { name: "max_query_size", path: "/max#max_query_size", default: "262144" },
        { name: "max_recursive_cte_evaluation_depth", path: "/max#max_recursive_cte_evaluation_depth", default: "1000" },
        { name: "max_replica_delay_for_distributed_queries", path: "/max#max_replica_delay_for_distributed_queries", default: "300" },
        { name: "max_reverse_dictionary_lookup_cache_size_bytes", path: "/max#max_reverse_dictionary_lookup_cache_size_bytes", default: "104857600" },
        { name: "max_sessions_for_user", path: "/max#max_sessions_for_user", default: "0" },
        { name: "max_subquery_depth", path: "/max#max_subquery_depth", default: "100" },
        { name: "max_table_size_to_drop", path: "/max#max_table_size_to_drop", default: "50000000000" },
        { name: "max_untracked_memory", path: "/max#max_untracked_memory", default: "4194304" },
        { name: "max_wkb_geometry_elements", path: "/max#max_wkb_geometry_elements", default: "1000000" }
      ],
      children: []
    },
    {
      label: "max_ast_*",
      count: 2,
      settings: [
        { name: "max_ast_depth", path: "/max-ast#max_ast_depth", default: "1000" },
        { name: "max_ast_elements", path: "/max-ast#max_ast_elements", default: "50000" }
      ],
      children: []
    },
    {
      label: "max_bytes_*",
      count: 23,
      settings: [
        { name: "max_bytes_before_external_distinct", path: "/max-bytes#max_bytes_before_external_distinct", default: "0" },
        { name: "max_bytes_before_external_group_by", path: "/max-bytes#max_bytes_before_external_group_by", default: "0" },
        { name: "max_bytes_before_external_join", path: "/max-bytes#max_bytes_before_external_join", default: "0" },
        { name: "max_bytes_before_external_limit_by", path: "/max-bytes#max_bytes_before_external_limit_by", default: "0" },
        { name: "max_bytes_before_external_set", path: "/max-bytes#max_bytes_before_external_set", default: "0" },
        { name: "max_bytes_before_external_sort", path: "/max-bytes#max_bytes_before_external_sort", default: "0" },
        { name: "max_bytes_before_remerge_sort", path: "/max-bytes#max_bytes_before_remerge_sort", default: "1000000000" },
        { name: "max_bytes_for_external_set_bloom_filter", path: "/max-bytes#max_bytes_for_external_set_bloom_filter", default: "134217728" },
        { name: "max_bytes_for_external_set_cache", path: "/max-bytes#max_bytes_for_external_set_cache", default: "134217728" },
        { name: "max_bytes_for_lazy_final", path: "/max-bytes#max_bytes_for_lazy_final", default: "256000000" },
        { name: "max_bytes_in_distinct", path: "/max-bytes#max_bytes_in_distinct", default: "0" },
        { name: "max_bytes_in_join", path: "/max-bytes#max_bytes_in_join", default: "0" },
        { name: "max_bytes_in_set", path: "/max-bytes#max_bytes_in_set", default: "0" },
        { name: "max_bytes_ratio_before_external_distinct", path: "/max-bytes#max_bytes_ratio_before_external_distinct", default: "0.5" },
        { name: "max_bytes_ratio_before_external_group_by", path: "/max-bytes#max_bytes_ratio_before_external_group_by", default: "0.5" },
        { name: "max_bytes_ratio_before_external_join", path: "/max-bytes#max_bytes_ratio_before_external_join", default: "0.5" },
        { name: "max_bytes_ratio_before_external_limit_by", path: "/max-bytes#max_bytes_ratio_before_external_limit_by", default: "0.5" },
        { name: "max_bytes_ratio_before_external_set", path: "/max-bytes#max_bytes_ratio_before_external_set", default: "0.5" },
        { name: "max_bytes_ratio_before_external_sort", path: "/max-bytes#max_bytes_ratio_before_external_sort", default: "0.5" },
        { name: "max_bytes_to_read", path: "/max-bytes#max_bytes_to_read", default: "0" },
        { name: "max_bytes_to_read_leaf", path: "/max-bytes#max_bytes_to_read_leaf", default: "0" },
        { name: "max_bytes_to_sort", path: "/max-bytes#max_bytes_to_sort", default: "0" },
        { name: "max_bytes_to_transfer", path: "/max-bytes#max_bytes_to_transfer", default: "0" }
      ],
      children: []
    },
    {
      label: "max_concurrent_*",
      count: 2,
      settings: [
        { name: "max_concurrent_queries_for_all_users", path: "/max-concurrent#max_concurrent_queries_for_all_users", default: "0" },
        { name: "max_concurrent_queries_for_user", path: "/max-concurrent#max_concurrent_queries_for_user", default: "0" }
      ],
      children: []
    },
    {
      label: "max_distributed_*",
      count: 2,
      settings: [
        { name: "max_distributed_connections", path: "/max-distributed#max_distributed_connections", default: "1024" },
        { name: "max_distributed_depth", path: "/max-distributed#max_distributed_depth", default: "5" }
      ],
      children: []
    },
    {
      label: "max_download_*",
      count: 2,
      settings: [
        { name: "max_download_buffer_size", path: "/max-download#max_download_buffer_size", default: "10485760" },
        { name: "max_download_threads", path: "/max-download#max_download_threads", default: "4" }
      ],
      children: []
    },
    {
      label: "max_execution_*",
      count: 4,
      settings: [
        { name: "max_execution_speed", path: "/max-execution#max_execution_speed", default: "0" },
        { name: "max_execution_speed_bytes", path: "/max-execution#max_execution_speed_bytes", default: "0" },
        { name: "max_execution_time", path: "/max-execution#max_execution_time", default: "0" },
        { name: "max_execution_time_leaf", path: "/max-execution#max_execution_time_leaf", default: "0" }
      ],
      children: []
    },
    {
      label: "max_hyperscan_*",
      count: 2,
      settings: [
        { name: "max_hyperscan_regexp_length", path: "/max-hyperscan#max_hyperscan_regexp_length", default: "0" },
        { name: "max_hyperscan_regexp_total_length", path: "/max-hyperscan#max_hyperscan_regexp_total_length", default: "0" }
      ],
      children: []
    },
    {
      label: "max_insert_*",
      count: 5,
      settings: [
        { name: "max_insert_block_size", path: "/max-insert#max_insert_block_size", default: "1048449" },
        { name: "max_insert_block_size_bytes", path: "/max-insert#max_insert_block_size_bytes", default: "0" },
        { name: "max_insert_delayed_streams_for_parallel_write", path: "/max-insert#max_insert_delayed_streams_for_parallel_write", default: "0" },
        { name: "max_insert_threads", path: "/max-insert#max_insert_threads", default: "auto(N)" },
        { name: "max_insert_threads_min_free_memory_per_thread", path: "/max-insert#max_insert_threads_min_free_memory_per_thread", default: "4294967296" }
      ],
      children: []
    },
    {
      label: "max_joined_*",
      count: 2,
      settings: [
        { name: "max_joined_block_size_bytes", path: "/max-joined#max_joined_block_size_bytes", default: "4194304" },
        { name: "max_joined_block_size_rows", path: "/max-joined#max_joined_block_size_rows", default: "65409" }
      ],
      children: []
    },
    {
      label: "max_local_*",
      count: 2,
      settings: [
        { name: "max_local_read_bandwidth", path: "/max-local#max_local_read_bandwidth", default: "0" },
        { name: "max_local_write_bandwidth", path: "/max-local#max_local_write_bandwidth", default: "0" }
      ],
      children: []
    },
    {
      label: "max_memory_usage_*",
      count: 2,
      settings: [
        { name: "max_memory_usage", path: "/max-memory-usage#max_memory_usage", default: "0" },
        { name: "max_memory_usage_for_user", path: "/max-memory-usage#max_memory_usage_for_user", default: "0" }
      ],
      children: []
    },
    {
      label: "max_network_*",
      count: 4,
      settings: [
        { name: "max_network_bandwidth", path: "/max-network#max_network_bandwidth", default: "0" },
        { name: "max_network_bandwidth_for_all_users", path: "/max-network#max_network_bandwidth_for_all_users", default: "0" },
        { name: "max_network_bandwidth_for_user", path: "/max-network#max_network_bandwidth_for_user", default: "0" },
        { name: "max_network_bytes", path: "/max-network#max_network_bytes", default: "0" }
      ],
      children: []
    },
    {
      label: "max_number_*",
      count: 3,
      settings: [
        { name: "max_number_of_partitions_for_independent_aggregation", path: "/max-number#max_number_of_partitions_for_independent_aggregation", default: "128" },
        { name: "max_number_of_partitions_for_independent_distinct", path: "/max-number#max_number_of_partitions_for_independent_distinct", default: "128" },
        { name: "max_number_of_partitions_for_independent_window", path: "/max-number#max_number_of_partitions_for_independent_window", default: "128" }
      ],
      children: []
    },
    {
      label: "max_parser_*",
      count: 2,
      settings: [
        { name: "max_parser_backtracks", path: "/max-parser#max_parser_backtracks", default: "1000000" },
        { name: "max_parser_depth", path: "/max-parser#max_parser_depth", default: "1000" }
      ],
      children: []
    },
    {
      label: "max_partitions_*",
      count: 2,
      settings: [
        { name: "max_partitions_per_insert_block", path: "/max-partitions#max_partitions_per_insert_block", default: "100" },
        { name: "max_partitions_to_read", path: "/max-partitions#max_partitions_to_read", default: "-1" }
      ],
      children: []
    },
    {
      label: "max_rand_*",
      count: 2,
      settings: [
        { name: "max_rand_distribution_parameter", path: "/max-rand#max_rand_distribution_parameter", default: "1000000" },
        { name: "max_rand_distribution_trials", path: "/max-rand#max_rand_distribution_trials", default: "1000000000" }
      ],
      children: []
    },
    {
      label: "max_read_buffer_size_*",
      count: 3,
      settings: [
        { name: "max_read_buffer_size", path: "/max-read-buffer-size#max_read_buffer_size", default: "1048576" },
        { name: "max_read_buffer_size_local_fs", path: "/max-read-buffer-size#max_read_buffer_size_local_fs", default: "131072" },
        { name: "max_read_buffer_size_remote_fs", path: "/max-read-buffer-size#max_read_buffer_size_remote_fs", default: "0" }
      ],
      children: []
    },
    {
      label: "max_remote_*",
      count: 2,
      settings: [
        { name: "max_remote_read_network_bandwidth", path: "/max-remote#max_remote_read_network_bandwidth", default: "0" },
        { name: "max_remote_write_network_bandwidth", path: "/max-remote#max_remote_write_network_bandwidth", default: "0" }
      ],
      children: []
    },
    {
      label: "max_result_*",
      count: 2,
      settings: [
        { name: "max_result_bytes", path: "/max-result#max_result_bytes", default: "0" },
        { name: "max_result_rows", path: "/max-result#max_result_rows", default: "0" }
      ],
      children: []
    },
    {
      label: "max_rows_*",
      count: 10,
      settings: [
        { name: "max_rows_for_lazy_final", path: "/max-rows#max_rows_for_lazy_final", default: "10000000" },
        { name: "max_rows_in_distinct", path: "/max-rows#max_rows_in_distinct", default: "0" },
        { name: "max_rows_in_join", path: "/max-rows#max_rows_in_join", default: "0" },
        { name: "max_rows_in_set", path: "/max-rows#max_rows_in_set", default: "0" },
        { name: "max_rows_in_set_to_optimize_join", path: "/max-rows#max_rows_in_set_to_optimize_join", default: "0" },
        { name: "max_rows_to_group_by", path: "/max-rows#max_rows_to_group_by", default: "0" },
        { name: "max_rows_to_read", path: "/max-rows#max_rows_to_read", default: "0" },
        { name: "max_rows_to_read_leaf", path: "/max-rows#max_rows_to_read_leaf", default: "0" },
        { name: "max_rows_to_sort", path: "/max-rows#max_rows_to_sort", default: "0" },
        { name: "max_rows_to_transfer", path: "/max-rows#max_rows_to_transfer", default: "0" }
      ],
      children: []
    },
    {
      label: "max_size_*",
      count: 2,
      settings: [
        { name: "max_size_to_preallocate_for_aggregation", path: "/max-size#max_size_to_preallocate_for_aggregation", default: "1000000000000" },
        { name: "max_size_to_preallocate_for_joins", path: "/max-size#max_size_to_preallocate_for_joins", default: "1000000000000" }
      ],
      children: []
    },
    {
      label: "max_skip_*",
      count: 2,
      settings: [
        { name: "max_skip_unavailable_shards_num", path: "/max-skip#max_skip_unavailable_shards_num", default: "0" },
        { name: "max_skip_unavailable_shards_ratio", path: "/max-skip#max_skip_unavailable_shards_ratio", default: "0" }
      ],
      children: []
    },
    {
      label: "max_streams_*",
      count: 6,
      settings: [
        { name: "max_streams_for_files_processing_in_cluster_functions", path: "/max-streams#max_streams_for_files_processing_in_cluster_functions", default: "0" },
        { name: "max_streams_for_merge_tree_reading", path: "/max-streams#max_streams_for_merge_tree_reading", default: "0" },
        { name: "max_streams_for_union_step", path: "/max-streams#max_streams_for_union_step", default: "0" },
        { name: "max_streams_for_union_step_to_max_threads_ratio", path: "/max-streams#max_streams_for_union_step_to_max_threads_ratio", default: "8" },
        { name: "max_streams_multiplier_for_merge_tables", path: "/max-streams#max_streams_multiplier_for_merge_tables", default: "5" },
        { name: "max_streams_to_max_threads_ratio", path: "/max-streams#max_streams_to_max_threads_ratio", default: "1" }
      ],
      children: []
    },
    {
      label: "max_temporary_*",
      count: 8,
      settings: [
        { name: "max_temporary_columns", path: "/max-temporary#max_temporary_columns", default: "0" },
        { name: "max_temporary_data_on_disk_size_for_query", path: "/max-temporary#max_temporary_data_on_disk_size_for_query", default: "0" },
        { name: "max_temporary_data_on_disk_size_for_user", path: "/max-temporary#max_temporary_data_on_disk_size_for_user", default: "0" },
        { name: "max_temporary_non_const_columns", path: "/max-temporary#max_temporary_non_const_columns", default: "0" },
        { name: "max_temporary_table_memory_usage", path: "/max-temporary#max_temporary_table_memory_usage", default: "0" },
        { name: "max_temporary_table_size_bytes_compressed", path: "/max-temporary#max_temporary_table_size_bytes_compressed", default: "0" },
        { name: "max_temporary_table_size_bytes_uncompressed", path: "/max-temporary#max_temporary_table_size_bytes_uncompressed", default: "0" },
        { name: "max_temporary_tables", path: "/max-temporary#max_temporary_tables", default: "0" }
      ],
      children: []
    },
    {
      label: "max_threads_*",
      count: 3,
      settings: [
        { name: "max_threads", path: "/max-threads#max_threads", default: "auto(N)" },
        { name: "max_threads_for_indexes", path: "/max-threads#max_threads_for_indexes", default: "0" },
        { name: "max_threads_min_free_memory_per_thread", path: "/max-threads#max_threads_min_free_memory_per_thread", default: "1073741824" }
      ],
      children: []
    },
    {
      label: "memory_*",
      count: 2,
      settings: [
        { name: "memory_tracker_fault_probability", path: "/memory#memory_tracker_fault_probability", default: "0" },
        { name: "memory_usage_overcommit_max_wait_microseconds", path: "/memory#memory_usage_overcommit_max_wait_microseconds", default: "5000000" }
      ],
      children: []
    },
    {
      label: "memory_overcommit_ratio_denominator_*",
      count: 2,
      settings: [
        { name: "memory_overcommit_ratio_denominator", path: "/memory-overcommit-ratio-denominator#memory_overcommit_ratio_denominator", default: "1073741824" },
        { name: "memory_overcommit_ratio_denominator_for_user", path: "/memory-overcommit-ratio-denominator#memory_overcommit_ratio_denominator_for_user", default: "1073741824" }
      ],
      children: []
    },
    {
      label: "memory_profiler_*",
      count: 4,
      settings: [
        { name: "memory_profiler_sample_max_allocation_size", path: "/memory-profiler#memory_profiler_sample_max_allocation_size", default: "0" },
        { name: "memory_profiler_sample_min_allocation_size", path: "/memory-profiler#memory_profiler_sample_min_allocation_size", default: "0" },
        { name: "memory_profiler_sample_probability", path: "/memory-profiler#memory_profiler_sample_probability", default: "0" },
        { name: "memory_profiler_step", path: "/memory-profiler#memory_profiler_step", default: "4194304" }
      ],
      children: []
    },
    {
      label: "merge_tree_*",
      count: 23,
      settings: [
        { name: "merge_tree_coarse_index_granularity", path: "/merge-tree#merge_tree_coarse_index_granularity", default: "8" },
        { name: "merge_tree_compact_parts_min_granules_to_multibuffer_read", path: "/merge-tree#merge_tree_compact_parts_min_granules_to_multibuffer_read", default: "16" },
        { name: "merge_tree_determine_task_size_by_prewhere_columns", path: "/merge-tree#merge_tree_determine_task_size_by_prewhere_columns", default: "1" },
        { name: "merge_tree_generic_exclusion_search_max_steps", path: "/merge-tree#merge_tree_generic_exclusion_search_max_steps", default: "0" },
        { name: "merge_tree_max_bytes_to_use_cache", path: "/merge-tree#merge_tree_max_bytes_to_use_cache", default: "2013265920" },
        { name: "merge_tree_max_rows_to_use_cache", path: "/merge-tree#merge_tree_max_rows_to_use_cache", default: "1048576" },
        { name: "merge_tree_min_bytes_for_concurrent_read", path: "/merge-tree#merge_tree_min_bytes_for_concurrent_read", default: "251658240" },
        { name: "merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem", path: "/merge-tree#merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem", default: "0" },
        { name: "merge_tree_min_bytes_for_seek", path: "/merge-tree#merge_tree_min_bytes_for_seek", default: "0" },
        { name: "merge_tree_min_bytes_per_read_stream", path: "/merge-tree#merge_tree_min_bytes_per_read_stream", default: "65536" },
        { name: "merge_tree_min_bytes_per_task_for_remote_reading", path: "/merge-tree#merge_tree_min_bytes_per_task_for_remote_reading", default: "2097152" },
        { name: "merge_tree_min_read_task_size", path: "/merge-tree#merge_tree_min_read_task_size", default: "8" },
        { name: "merge_tree_min_rows_for_concurrent_read", path: "/merge-tree#merge_tree_min_rows_for_concurrent_read", default: "163840" },
        { name: "merge_tree_min_rows_for_concurrent_read_for_remote_filesystem", path: "/merge-tree#merge_tree_min_rows_for_concurrent_read_for_remote_filesystem", default: "0" },
        { name: "merge_tree_min_rows_for_seek", path: "/merge-tree#merge_tree_min_rows_for_seek", default: "0" },
        { name: "merge_tree_prefetch_json_shared_data_substreams", path: "/merge-tree#merge_tree_prefetch_json_shared_data_substreams", default: "1" },
        { name: "merge_tree_read_end_tasks_per_stream", path: "/merge-tree#merge_tree_read_end_tasks_per_stream", default: "32" },
        {
          name: "merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability",
          path: "/merge-tree#merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability",
          default: "0"
        },
        { name: "merge_tree_storage_snapshot_sleep_ms", path: "/merge-tree#merge_tree_storage_snapshot_sleep_ms", default: "0" },
        { name: "merge_tree_use_const_size_tasks_for_remote_reading", path: "/merge-tree#merge_tree_use_const_size_tasks_for_remote_reading", default: "1" },
        { name: "merge_tree_use_deserialization_prefixes_cache", path: "/merge-tree#merge_tree_use_deserialization_prefixes_cache", default: "1" },
        { name: "merge_tree_use_prefixes_deserialization_thread_pool", path: "/merge-tree#merge_tree_use_prefixes_deserialization_thread_pool", default: "1" },
        { name: "merge_tree_use_v1_object_and_dynamic_serialization", path: "/merge-tree#merge_tree_use_v1_object_and_dynamic_serialization", default: "0" }
      ],
      children: []
    },
    {
      label: "metrics_perf_*",
      count: 2,
      settings: [
        { name: "metrics_perf_events_enabled", path: "/metrics-perf#metrics_perf_events_enabled", default: "0" },
        { name: "metrics_perf_events_list", path: "/metrics-perf#metrics_perf_events_list", default: '""' }
      ],
      children: []
    },
    {
      label: "min_*",
      count: 11,
      settings: [
        { name: "min_chunk_bytes_for_parallel_parsing", path: "/min#min_chunk_bytes_for_parallel_parsing", default: "10485760" },
        { name: "min_compress_block_size", path: "/min#min_compress_block_size", default: "65536" },
        { name: "min_filtered_ratio_for_lazy_final", path: "/min#min_filtered_ratio_for_lazy_final", default: "0.5" },
        { name: "min_hit_rate_to_use_consecutive_keys_optimization", path: "/min#min_hit_rate_to_use_consecutive_keys_optimization", default: "0.5" },
        { name: "min_marks_per_part_to_load_statistics", path: "/min#min_marks_per_part_to_load_statistics", default: "64" },
        { name: "min_os_cpu_wait_time_ratio_to_throw", path: "/min#min_os_cpu_wait_time_ratio_to_throw", default: "0" },
        { name: "min_outstreams_per_resize_after_split", path: "/min#min_outstreams_per_resize_after_split", default: "24" },
        { name: "min_rows_for_packed_string_keys_in_hash_join", path: "/min#min_rows_for_packed_string_keys_in_hash_join", default: "100000" },
        { name: "min_rows_ratio_for_hash_join_row_store", path: "/min#min_rows_ratio_for_hash_join_row_store", default: "3" },
        { name: "min_string_column_bytes_for_hash_join_row_store", path: "/min#min_string_column_bytes_for_hash_join_row_store", default: "8388608" },
        { name: "min_table_rows_to_use_projection_index", path: "/min#min_table_rows_to_use_projection_index", default: "1000000" }
      ],
      children: []
    },
    {
      label: "min_bytes_*",
      count: 5,
      settings: [
        { name: "min_bytes_before_external_group_by", path: "/min-bytes#min_bytes_before_external_group_by", default: "0" },
        { name: "min_bytes_before_external_sort", path: "/min-bytes#min_bytes_before_external_sort", default: "0" },
        { name: "min_bytes_to_spill", path: "/min-bytes#min_bytes_to_spill", default: "67108864" },
        { name: "min_bytes_to_use_direct_io", path: "/min-bytes#min_bytes_to_use_direct_io", default: "0" },
        { name: "min_bytes_to_use_mmap_io", path: "/min-bytes#min_bytes_to_use_mmap_io", default: "0" }
      ],
      children: []
    },
    {
      label: "min_count_*",
      count: 4,
      settings: [
        { name: "min_count_to_compile_aggregate_expression", path: "/min-count#min_count_to_compile_aggregate_expression", default: "3" },
        { name: "min_count_to_compile_expression", path: "/min-count#min_count_to_compile_expression", default: "3" },
        { name: "min_count_to_compile_regular_expression", path: "/min-count#min_count_to_compile_regular_expression", default: "3" },
        { name: "min_count_to_compile_sort_description", path: "/min-count#min_count_to_compile_sort_description", default: "3" }
      ],
      children: []
    },
    {
      label: "min_execution_speed_*",
      count: 2,
      settings: [
        { name: "min_execution_speed", path: "/min-execution-speed#min_execution_speed", default: "0" },
        { name: "min_execution_speed_bytes", path: "/min-execution-speed#min_execution_speed_bytes", default: "0" }
      ],
      children: []
    },
    {
      label: "min_external_*",
      count: 2,
      settings: [
        { name: "min_external_table_block_size_bytes", path: "/min-external#min_external_table_block_size_bytes", default: "268402944" },
        { name: "min_external_table_block_size_rows", path: "/min-external#min_external_table_block_size_rows", default: "1048449" }
      ],
      children: []
    },
    {
      label: "min_free_*",
      count: 3,
      settings: [
        { name: "min_free_disk_bytes_to_perform_insert", path: "/min-free#min_free_disk_bytes_to_perform_insert", default: "0" },
        { name: "min_free_disk_ratio_to_perform_insert", path: "/min-free#min_free_disk_ratio_to_perform_insert", default: "0" },
        { name: "min_free_disk_space_for_temporary_data", path: "/min-free#min_free_disk_space_for_temporary_data", default: "0" }
      ],
      children: []
    },
    {
      label: "min_insert_*",
      count: 4,
      settings: [
        { name: "min_insert_block_size_bytes", path: "/min-insert#min_insert_block_size_bytes", default: "268402944" },
        { name: "min_insert_block_size_bytes_for_materialized_views", path: "/min-insert#min_insert_block_size_bytes_for_materialized_views", default: "0" },
        { name: "min_insert_block_size_rows", path: "/min-insert#min_insert_block_size_rows", default: "1048449" },
        { name: "min_insert_block_size_rows_for_materialized_views", path: "/min-insert#min_insert_block_size_rows_for_materialized_views", default: "0" }
      ],
      children: []
    },
    {
      label: "min_joined_*",
      count: 2,
      settings: [
        { name: "min_joined_block_size_bytes", path: "/min-joined#min_joined_block_size_bytes", default: "524288" },
        { name: "min_joined_block_size_rows", path: "/min-joined#min_joined_block_size_rows", default: "65409" }
      ],
      children: []
    },
    {
      label: "move_*",
      count: 2,
      settings: [
        { name: "move_all_conditions_to_prewhere", path: "/move#move_all_conditions_to_prewhere", default: "1" },
        { name: "move_primary_key_columns_to_end_of_prewhere", path: "/move#move_primary_key_columns_to_end_of_prewhere", default: "1" }
      ],
      children: []
    },
    {
      label: "mutations_*",
      count: 2,
      settings: [
        { name: "mutations_max_literal_size_to_replace", path: "/mutations#mutations_max_literal_size_to_replace", default: "16384" },
        { name: "mutations_sync", path: "/mutations#mutations_sync", default: "0" }
      ],
      children: []
    },
    {
      label: "mutations_execute_*",
      count: 2,
      settings: [
        { name: "mutations_execute_nondeterministic_on_initiator", path: "/mutations-execute#mutations_execute_nondeterministic_on_initiator", default: "0" },
        { name: "mutations_execute_subqueries_on_initiator", path: "/mutations-execute#mutations_execute_subqueries_on_initiator", default: "0" }
      ],
      children: []
    },
    {
      label: "mysql_*",
      count: 2,
      settings: [
        { name: "mysql_datatypes_support_level", path: "/mysql#mysql_datatypes_support_level", default: "decimal,datetime64,date2Date32,geometry" },
        { name: "mysql_max_rows_to_insert", path: "/mysql#mysql_max_rows_to_insert", default: "65536" }
      ],
      children: []
    },
    {
      label: "mysql_map_*",
      count: 2,
      settings: [
        { name: "mysql_map_fixed_string_to_text_in_show_columns", path: "/mysql-map#mysql_map_fixed_string_to_text_in_show_columns", default: "1" },
        { name: "mysql_map_string_to_text_in_show_columns", path: "/mysql-map#mysql_map_string_to_text_in_show_columns", default: "1" }
      ],
      children: []
    },
    {
      label: "network_*",
      count: 2,
      settings: [
        { name: "network_compression_method", path: "/network#network_compression_method", default: "ZSTD" },
        { name: "network_zstd_compression_level", path: "/network#network_zstd_compression_level", default: "3" }
      ],
      children: []
    },
    {
      label: "number_of_*",
      count: 2,
      settings: [
        { name: "number_of_mutations_to_delay", path: "/number-of#number_of_mutations_to_delay", default: "0" },
        { name: "number_of_mutations_to_throw", path: "/number-of#number_of_mutations_to_throw", default: "0" }
      ],
      children: []
    },
    {
      label: "obfuscate_markov_*",
      count: 6,
      settings: [
        { name: "obfuscate_markov_determinator_sliding_window_size", path: "/obfuscate-markov#obfuscate_markov_determinator_sliding_window_size", default: "8" },
        { name: "obfuscate_markov_frequency_add", path: "/obfuscate-markov#obfuscate_markov_frequency_add", default: "0" },
        { name: "obfuscate_markov_frequency_cutoff", path: "/obfuscate-markov#obfuscate_markov_frequency_cutoff", default: "5" },
        { name: "obfuscate_markov_frequency_desaturate", path: "/obfuscate-markov#obfuscate_markov_frequency_desaturate", default: "0" },
        { name: "obfuscate_markov_num_buckets_cutoff", path: "/obfuscate-markov#obfuscate_markov_num_buckets_cutoff", default: "0" },
        { name: "obfuscate_markov_order", path: "/obfuscate-markov#obfuscate_markov_order", default: "5" }
      ],
      children: []
    },
    {
      label: "odbc_bridge_*",
      count: 2,
      settings: [
        { name: "odbc_bridge_connection_pool_size", path: "/odbc-bridge#odbc_bridge_connection_pool_size", default: "16" },
        { name: "odbc_bridge_use_connection_pooling", path: "/odbc-bridge#odbc_bridge_use_connection_pooling", default: "1" }
      ],
      children: []
    },
    {
      label: "opentelemetry_start_*",
      count: 2,
      settings: [
        { name: "opentelemetry_start_keeper_trace_probability", path: "/opentelemetry-start#opentelemetry_start_keeper_trace_probability", default: "auto" },
        { name: "opentelemetry_start_trace_probability", path: "/opentelemetry-start#opentelemetry_start_trace_probability", default: "0" }
      ],
      children: []
    },
    {
      label: "opentelemetry_trace_*",
      count: 3,
      settings: [
        { name: "opentelemetry_trace_cpu_scheduling", path: "/opentelemetry-trace#opentelemetry_trace_cpu_scheduling", default: "0" },
        { name: "opentelemetry_trace_processors", path: "/opentelemetry-trace#opentelemetry_trace_processors", default: "0" },
        { name: "opentelemetry_trace_stateless_worker_discovery", path: "/opentelemetry-trace#opentelemetry_trace_stateless_worker_discovery", default: "0" }
      ],
      children: []
    },
    {
      label: "optimize_*",
      count: 34,
      settings: [
        { name: "optimize_aggregators_of_group_by_keys", path: "/optimize#optimize_aggregators_of_group_by_keys", default: "1" },
        { name: "optimize_append_index", path: "/optimize#optimize_append_index", default: "0" },
        { name: "optimize_arithmetic_operations_in_aggregate_functions", path: "/optimize#optimize_arithmetic_operations_in_aggregate_functions", default: "1" },
        { name: "optimize_const_name_size", path: "/optimize#optimize_const_name_size", default: "256" },
        { name: "optimize_constant_columns_after_filter", path: "/optimize#optimize_constant_columns_after_filter", default: "1" },
        { name: "optimize_count_from_files", path: "/optimize#optimize_count_from_files", default: "1" },
        { name: "optimize_dictget_tuple_element", path: "/optimize#optimize_dictget_tuple_element", default: "1" },
        { name: "optimize_distinct_in_order", path: "/optimize#optimize_distinct_in_order", default: "1" },
        { name: "optimize_distributed_group_by_sharding_key", path: "/optimize#optimize_distributed_group_by_sharding_key", default: "1" },
        { name: "optimize_dry_run_check_part", path: "/optimize#optimize_dry_run_check_part", default: "1" },
        { name: "optimize_empty_string_comparisons", path: "/optimize#optimize_empty_string_comparisons", default: "1" },
        { name: "optimize_extract_common_expressions", path: "/optimize#optimize_extract_common_expressions", default: "1" },
        { name: "optimize_functions_to_subcolumns", path: "/optimize#optimize_functions_to_subcolumns", default: "1" },
        { name: "optimize_insert_select_in_order", path: "/optimize#optimize_insert_select_in_order", default: "1" },
        { name: "optimize_inverse_dictionary_lookup", path: "/optimize#optimize_inverse_dictionary_lookup", default: "1" },
        { name: "optimize_multiif_to_if", path: "/optimize#optimize_multiif_to_if", default: "1" },
        { name: "optimize_mutations_with_partition_pruning", path: "/optimize#optimize_mutations_with_partition_pruning", default: "1" },
        { name: "optimize_normalize_count_variants", path: "/optimize#optimize_normalize_count_variants", default: "1" },
        { name: "optimize_on_insert", path: "/optimize#optimize_on_insert", default: "1" },
        { name: "optimize_prewhere_after_pushdown", path: "/optimize#optimize_prewhere_after_pushdown", default: "0" },
        { name: "optimize_projection_skip_index_ratio", path: "/optimize#optimize_projection_skip_index_ratio", default: "0.5" },
        { name: "optimize_qbit_distance_function_reads", path: "/optimize#optimize_qbit_distance_function_reads", default: "1" },
        { name: "optimize_read_in_order", path: "/optimize#optimize_read_in_order", default: "1" },
        { name: "optimize_read_in_reverse_order_final", path: "/optimize#optimize_read_in_reverse_order_final", default: "1" },
        { name: "optimize_respect_aliases", path: "/optimize#optimize_respect_aliases", default: "1" },
        { name: "optimize_sorting_by_input_stream_properties", path: "/optimize#optimize_sorting_by_input_stream_properties", default: "1" },
        { name: "optimize_substitute_columns", path: "/optimize#optimize_substitute_columns", default: "0" },
        { name: "optimize_syntax_fuse_functions", path: "/optimize#optimize_syntax_fuse_functions", default: "1" },
        { name: "optimize_throw_if_noop", path: "/optimize#optimize_throw_if_noop", default: "0" },
        { name: "optimize_time_filter_with_preimage", path: "/optimize#optimize_time_filter_with_preimage", default: "1" },
        { name: "optimize_truncate_order_by_after_group_by_keys", path: "/optimize#optimize_truncate_order_by_after_group_by_keys", default: "1" },
        { name: "optimize_uniq_exact_radix_partitioning", path: "/optimize#optimize_uniq_exact_radix_partitioning", default: "1" },
        { name: "optimize_uniq_to_count", path: "/optimize#optimize_uniq_to_count", default: "1" },
        { name: "optimize_using_constraints", path: "/optimize#optimize_using_constraints", default: "0" }
      ],
      children: []
    },
    {
      label: "optimize_aggregation_in_order_*",
      count: 2,
      settings: [
        { name: "optimize_aggregation_in_order", path: "/optimize-aggregation-in-order#optimize_aggregation_in_order", default: "0" },
        { name: "optimize_aggregation_in_order_limit", path: "/optimize-aggregation-in-order#optimize_aggregation_in_order_limit", default: "1" }
      ],
      children: []
    },
    {
      label: "optimize_and_compare_chain_*",
      count: 2,
      settings: [
        { name: "optimize_and_compare_chain", path: "/optimize-and-compare-chain#optimize_and_compare_chain", default: "1" },
        { name: "optimize_and_compare_chain_max_hash_work", path: "/optimize-and-compare-chain#optimize_and_compare_chain_max_hash_work", default: "5000000" }
      ],
      children: []
    },
    {
      label: "optimize_group_*",
      count: 2,
      settings: [
        { name: "optimize_group_by_constant_keys", path: "/optimize-group#optimize_group_by_constant_keys", default: "1" },
        { name: "optimize_group_by_function_keys", path: "/optimize-group#optimize_group_by_function_keys", default: "1" }
      ],
      children: []
    },
    {
      label: "optimize_if_*",
      count: 3,
      settings: [
        { name: "optimize_if_chain_to_multiif", path: "/optimize-if#optimize_if_chain_to_multiif", default: "0" },
        { name: "optimize_if_transform_const_strings_to_lowcardinality", path: "/optimize-if#optimize_if_transform_const_strings_to_lowcardinality", default: "1" },
        { name: "optimize_if_transform_strings_to_enum", path: "/optimize-if#optimize_if_transform_strings_to_enum", default: "0" }
      ],
      children: []
    },
    {
      label: "optimize_injective_*",
      count: 3,
      settings: [
        { name: "optimize_injective_functions_in_group_by", path: "/optimize-injective#optimize_injective_functions_in_group_by", default: "1" },
        { name: "optimize_injective_functions_in_limit_by", path: "/optimize-injective#optimize_injective_functions_in_limit_by", default: "1" },
        { name: "optimize_injective_functions_inside_uniq", path: "/optimize-injective#optimize_injective_functions_inside_uniq", default: "1" }
      ],
      children: []
    },
    {
      label: "optimize_limit_*",
      count: 2,
      settings: [
        { name: "optimize_limit_by_function_keys", path: "/optimize-limit#optimize_limit_by_function_keys", default: "1" },
        { name: "optimize_limit_by_in_order", path: "/optimize-limit#optimize_limit_by_in_order", default: "1" }
      ],
      children: []
    },
    {
      label: "optimize_min_*",
      count: 3,
      settings: [
        { name: "optimize_min_equality_disjunction_chain_length", path: "/optimize-min#optimize_min_equality_disjunction_chain_length", default: "3" },
        { name: "optimize_min_inequality_conjunction_chain_length", path: "/optimize-min#optimize_min_inequality_conjunction_chain_length", default: "3" },
        { name: "optimize_min_max_from_files", path: "/optimize-min#optimize_min_max_from_files", default: "1" }
      ],
      children: []
    },
    {
      label: "optimize_move_to_prewhere_*",
      count: 3,
      settings: [
        { name: "optimize_move_to_prewhere", path: "/optimize-move-to-prewhere#optimize_move_to_prewhere", default: "1" },
        { name: "optimize_move_to_prewhere_if_final", path: "/optimize-move-to-prewhere#optimize_move_to_prewhere_if_final", default: "1" },
        { name: "optimize_move_to_prewhere_respect_short_circuit", path: "/optimize-move-to-prewhere#optimize_move_to_prewhere_respect_short_circuit", default: "1" }
      ],
      children: []
    },
    {
      label: "optimize_or_like_chain_*",
      count: 3,
      settings: [
        { name: "optimize_or_like_chain", path: "/optimize-or-like-chain#optimize_or_like_chain", default: "1" },
        { name: "optimize_or_like_chain_min_patterns", path: "/optimize-or-like-chain#optimize_or_like_chain_min_patterns", default: "10" },
        { name: "optimize_or_like_chain_min_substrings", path: "/optimize-or-like-chain#optimize_or_like_chain_min_substrings", default: "4" }
      ],
      children: []
    },
    {
      label: "optimize_redundant_*",
      count: 3,
      settings: [
        { name: "optimize_redundant_comparisons", path: "/optimize-redundant#optimize_redundant_comparisons", default: "1" },
        { name: "optimize_redundant_distinct_in_aggregate_functions", path: "/optimize-redundant#optimize_redundant_distinct_in_aggregate_functions", default: "1" },
        { name: "optimize_redundant_functions_in_order_by", path: "/optimize-redundant#optimize_redundant_functions_in_order_by", default: "1" }
      ],
      children: []
    },
    {
      label: "optimize_rewrite_*",
      count: 8,
      settings: [
        { name: "optimize_rewrite_aggregate_function_or_null", path: "/optimize-rewrite#optimize_rewrite_aggregate_function_or_null", default: "1" },
        { name: "optimize_rewrite_aggregate_function_with_if", path: "/optimize-rewrite#optimize_rewrite_aggregate_function_with_if", default: "1" },
        { name: "optimize_rewrite_array_exists_to_has", path: "/optimize-rewrite#optimize_rewrite_array_exists_to_has", default: "1" },
        { name: "optimize_rewrite_array_filter_length_to_array_count", path: "/optimize-rewrite#optimize_rewrite_array_filter_length_to_array_count", default: "1" },
        { name: "optimize_rewrite_has_to_in", path: "/optimize-rewrite#optimize_rewrite_has_to_in", default: "1" },
        { name: "optimize_rewrite_like_perfect_affix", path: "/optimize-rewrite#optimize_rewrite_like_perfect_affix", default: "1" },
        { name: "optimize_rewrite_regexp_functions", path: "/optimize-rewrite#optimize_rewrite_regexp_functions", default: "1" },
        { name: "optimize_rewrite_sum_if_to_count_if", path: "/optimize-rewrite#optimize_rewrite_sum_if_to_count_if", default: "1" }
      ],
      children: []
    },
    {
      label: "optimize_skip_*",
      count: 5,
      settings: [
        { name: "optimize_skip_merged_partitions", path: "/optimize-skip#optimize_skip_merged_partitions", default: "0" },
        { name: "optimize_skip_unused_shards", path: "/optimize-skip#optimize_skip_unused_shards", default: "0" },
        { name: "optimize_skip_unused_shards_limit", path: "/optimize-skip#optimize_skip_unused_shards_limit", default: "1000" },
        { name: "optimize_skip_unused_shards_nesting", path: "/optimize-skip#optimize_skip_unused_shards_nesting", default: "0" },
        { name: "optimize_skip_unused_shards_rewrite_in", path: "/optimize-skip#optimize_skip_unused_shards_rewrite_in", default: "1" }
      ],
      children: []
    },
    {
      label: "optimize_trivial_*",
      count: 7,
      settings: [
        { name: "optimize_trivial_approximate_count_query", path: "/optimize-trivial#optimize_trivial_approximate_count_query", default: "0" },
        { name: "optimize_trivial_count_query", path: "/optimize-trivial#optimize_trivial_count_query", default: "1" },
        { name: "optimize_trivial_count_with_sparsity_filter", path: "/optimize-trivial#optimize_trivial_count_with_sparsity_filter", default: "1" },
        { name: "optimize_trivial_group_by_limit_query", path: "/optimize-trivial#optimize_trivial_group_by_limit_query", default: "1" },
        { name: "optimize_trivial_insert_select", path: "/optimize-trivial#optimize_trivial_insert_select", default: "0" },
        { name: "optimize_trivial_min_max_query", path: "/optimize-trivial#optimize_trivial_min_max_query", default: "1" },
        { name: "optimize_trivial_view_pushdown_to_distributed", path: "/optimize-trivial#optimize_trivial_view_pushdown_to_distributed", default: "1" }
      ],
      children: []
    },
    {
      label: "optimize_use_*",
      count: 3,
      settings: [
        { name: "optimize_use_implicit_projections", path: "/optimize-use#optimize_use_implicit_projections", default: "1" },
        { name: "optimize_use_projection_filtering", path: "/optimize-use#optimize_use_projection_filtering", default: "1" },
        { name: "optimize_use_projections", path: "/optimize-use#optimize_use_projections", default: "1" }
      ],
      children: []
    },
    {
      label: "os_threads_*",
      count: 2,
      settings: [
        { name: "os_threads_nice_value_materialized_view", path: "/os-threads#os_threads_nice_value_materialized_view", default: "0" },
        { name: "os_threads_nice_value_query", path: "/os-threads#os_threads_nice_value_query", default: "0" }
      ],
      children: []
    },
    {
      label: "page_cache_*",
      count: 5,
      settings: [
        { name: "page_cache_block_size", path: "/page-cache#page_cache_block_size", default: "1048576" },
        { name: "page_cache_inject_eviction", path: "/page-cache#page_cache_inject_eviction", default: "0" },
        { name: "page_cache_lookahead_blocks", path: "/page-cache#page_cache_lookahead_blocks", default: "16" },
        { name: "page_cache_max_blocks_per_read", path: "/page-cache#page_cache_max_blocks_per_read", default: "256" },
        { name: "page_cache_max_coalesced_bytes", path: "/page-cache#page_cache_max_coalesced_bytes", default: "16777216" }
      ],
      children: []
    },
    {
      label: "parallel_*",
      count: 5,
      settings: [
        { name: "parallel_distributed_insert_select", path: "/parallel#parallel_distributed_insert_select", default: "2" },
        { name: "parallel_hash_join_threshold", path: "/parallel#parallel_hash_join_threshold", default: "100000" },
        { name: "parallel_non_joined_rows_processing", path: "/parallel#parallel_non_joined_rows_processing", default: "1" },
        { name: "parallel_replica_offset", path: "/parallel#parallel_replica_offset", default: "0" },
        { name: "parallel_view_processing", path: "/parallel#parallel_view_processing", default: "0" }
      ],
      children: []
    },
    {
      label: "parallel_replicas_*",
      count: 23,
      settings: [
        { name: "parallel_replicas_allow_in_with_subquery", path: "/parallel-replicas#parallel_replicas_allow_in_with_subquery", default: "1" },
        { name: "parallel_replicas_allow_materialized_views", path: "/parallel-replicas#parallel_replicas_allow_materialized_views", default: "1" },
        { name: "parallel_replicas_allow_merge_tables", path: "/parallel-replicas#parallel_replicas_allow_merge_tables", default: "0" },
        { name: "parallel_replicas_allow_view_over_mergetree", path: "/parallel-replicas#parallel_replicas_allow_view_over_mergetree", default: "0" },
        { name: "parallel_replicas_connect_timeout_ms", path: "/parallel-replicas#parallel_replicas_connect_timeout_ms", default: "300" },
        { name: "parallel_replicas_count", path: "/parallel-replicas#parallel_replicas_count", default: "0" },
        { name: "parallel_replicas_custom_key", path: "/parallel-replicas#parallel_replicas_custom_key", default: '""' },
        { name: "parallel_replicas_custom_key_range_lower", path: "/parallel-replicas#parallel_replicas_custom_key_range_lower", default: "0" },
        { name: "parallel_replicas_custom_key_range_upper", path: "/parallel-replicas#parallel_replicas_custom_key_range_upper", default: "0" },
        { name: "parallel_replicas_filter_pushdown", path: "/parallel-replicas#parallel_replicas_filter_pushdown", default: "1" },
        { name: "parallel_replicas_for_cluster_engines", path: "/parallel-replicas#parallel_replicas_for_cluster_engines", default: "1" },
        { name: "parallel_replicas_for_non_replicated_merge_tree", path: "/parallel-replicas#parallel_replicas_for_non_replicated_merge_tree", default: "0" },
        { name: "parallel_replicas_for_object_storage_tables", path: "/parallel-replicas#parallel_replicas_for_object_storage_tables", default: "1" },
        { name: "parallel_replicas_for_queries_with_multiple_tables", path: "/parallel-replicas#parallel_replicas_for_queries_with_multiple_tables", default: "1" },
        { name: "parallel_replicas_index_analysis_only_on_coordinator", path: "/parallel-replicas#parallel_replicas_index_analysis_only_on_coordinator", default: "1" },
        { name: "parallel_replicas_local_plan", path: "/parallel-replicas#parallel_replicas_local_plan", default: "1" },
        { name: "parallel_replicas_mark_segment_size", path: "/parallel-replicas#parallel_replicas_mark_segment_size", default: "0" },
        { name: "parallel_replicas_min_number_of_rows_per_replica", path: "/parallel-replicas#parallel_replicas_min_number_of_rows_per_replica", default: "0" },
        { name: "parallel_replicas_mode", path: "/parallel-replicas#parallel_replicas_mode", default: "read_tasks" },
        { name: "parallel_replicas_plan_based", path: "/parallel-replicas#parallel_replicas_plan_based", default: "1" },
        { name: "parallel_replicas_prefer_local_join", path: "/parallel-replicas#parallel_replicas_prefer_local_join", default: "1" },
        { name: "parallel_replicas_prefer_local_replica", path: "/parallel-replicas#parallel_replicas_prefer_local_replica", default: "1" },
        { name: "parallel_replicas_support_projection", path: "/parallel-replicas#parallel_replicas_support_projection", default: "1" }
      ],
      children: []
    },
    {
      label: "parsedatetime_*",
      count: 2,
      settings: [
        { name: "parsedatetime_e_requires_space_padding", path: "/parsedatetime#parsedatetime_e_requires_space_padding", default: "0" },
        { name: "parsedatetime_parse_without_leading_zeros", path: "/parsedatetime#parsedatetime_parse_without_leading_zeros", default: "1" }
      ],
      children: []
    },
    {
      label: "partial_merge_*",
      count: 2,
      settings: [
        { name: "partial_merge_join_left_table_buffer_bytes", path: "/partial-merge#partial_merge_join_left_table_buffer_bytes", default: "0" },
        { name: "partial_merge_join_rows_in_right_blocks", path: "/partial-merge#partial_merge_join_rows_in_right_blocks", default: "65536" }
      ],
      children: []
    },
    {
      label: "parts_to_*",
      count: 2,
      settings: [
        { name: "parts_to_delay_insert", path: "/parts-to#parts_to_delay_insert", default: "0" },
        { name: "parts_to_throw_insert", path: "/parts-to#parts_to_throw_insert", default: "0" }
      ],
      children: []
    },
    {
      label: "postgresql_connection_*",
      count: 5,
      settings: [
        { name: "postgresql_connection_attempt_timeout", path: "/postgresql-connection#postgresql_connection_attempt_timeout", default: "2" },
        { name: "postgresql_connection_pool_auto_close_connection", path: "/postgresql-connection#postgresql_connection_pool_auto_close_connection", default: "0" },
        { name: "postgresql_connection_pool_retries", path: "/postgresql-connection#postgresql_connection_pool_retries", default: "2" },
        { name: "postgresql_connection_pool_size", path: "/postgresql-connection#postgresql_connection_pool_size", default: "16" },
        { name: "postgresql_connection_pool_wait_timeout", path: "/postgresql-connection#postgresql_connection_pool_wait_timeout", default: "5000" }
      ],
      children: []
    },
    {
      label: "prefer_*",
      count: 6,
      settings: [
        { name: "prefer_column_name_to_alias", path: "/prefer#prefer_column_name_to_alias", default: "0" },
        { name: "prefer_external_sort_block_bytes", path: "/prefer#prefer_external_sort_block_bytes", default: "16744704" },
        { name: "prefer_global_in_and_join", path: "/prefer#prefer_global_in_and_join", default: "0" },
        { name: "prefer_localhost_replica", path: "/prefer#prefer_localhost_replica", default: "1" },
        { name: "prefer_optimize_projection", path: "/prefer#prefer_optimize_projection", default: "0" },
        { name: "prefer_warmed_unmerged_parts_seconds", path: "/prefer#prefer_warmed_unmerged_parts_seconds", default: "0" }
      ],
      children: []
    },
    {
      label: "preferred_*",
      count: 3,
      settings: [
        { name: "preferred_block_size_bytes", path: "/preferred#preferred_block_size_bytes", default: "1000000" },
        { name: "preferred_max_column_in_block_size_bytes", path: "/preferred#preferred_max_column_in_block_size_bytes", default: "0" },
        { name: "preferred_optimize_projection_name", path: "/preferred#preferred_optimize_projection_name", default: '""' }
      ],
      children: []
    },
    {
      label: "promql_*",
      count: 5,
      settings: [
        { name: "promql_database", path: "/promql#promql_database", default: '""' },
        { name: "promql_evaluation_time", path: "/promql#promql_evaluation_time", default: "auto" },
        { name: "promql_max_points_per_series", path: "/promql#promql_max_points_per_series", default: "11000" },
        { name: "promql_push_down_label_matchers", path: "/promql#promql_push_down_label_matchers", default: "1" },
        { name: "promql_table", path: "/promql#promql_table", default: '""' }
      ],
      children: []
    },
    {
      label: "query_cache_*",
      count: 14,
      settings: [
        { name: "query_cache_compress_entries", path: "/query-cache#query_cache_compress_entries", default: "1" },
        { name: "query_cache_for_subqueries", path: "/query-cache#query_cache_for_subqueries", default: "0" },
        { name: "query_cache_max_entries", path: "/query-cache#query_cache_max_entries", default: "0" },
        { name: "query_cache_max_size_in_bytes", path: "/query-cache#query_cache_max_size_in_bytes", default: "0" },
        { name: "query_cache_min_query_duration", path: "/query-cache#query_cache_min_query_duration", default: "0" },
        { name: "query_cache_min_query_runs", path: "/query-cache#query_cache_min_query_runs", default: "0" },
        { name: "query_cache_nondeterministic_function_handling", path: "/query-cache#query_cache_nondeterministic_function_handling", default: "throw" },
        { name: "query_cache_on_disk_cache_name", path: "/query-cache#query_cache_on_disk_cache_name", default: '""' },
        { name: "query_cache_on_disk_codec", path: "/query-cache#query_cache_on_disk_codec", default: "ZSTD(3)" },
        { name: "query_cache_share_between_users", path: "/query-cache#query_cache_share_between_users", default: "0" },
        { name: "query_cache_squash_partial_results", path: "/query-cache#query_cache_squash_partial_results", default: "1" },
        { name: "query_cache_system_table_handling", path: "/query-cache#query_cache_system_table_handling", default: "throw" },
        { name: "query_cache_tag", path: "/query-cache#query_cache_tag", default: '""' },
        { name: "query_cache_ttl", path: "/query-cache#query_cache_ttl", default: "60" }
      ],
      children: []
    },
    {
      label: "query_plan_*",
      count: 64,
      settings: [
        { name: "query_plan_aggregation_bucket_top_k", path: "/query-plan#query_plan_aggregation_bucket_top_k", default: "1" },
        { name: "query_plan_aggregation_having_prefilter", path: "/query-plan#query_plan_aggregation_having_prefilter", default: "1" },
        { name: "query_plan_convert_any_join_to_semi_or_anti_join", path: "/query-plan#query_plan_convert_any_join_to_semi_or_anti_join", default: "1" },
        { name: "query_plan_convert_join_to_in", path: "/query-plan#query_plan_convert_join_to_in", default: "0" },
        { name: "query_plan_convert_outer_join_to_inner_join", path: "/query-plan#query_plan_convert_outer_join_to_inner_join", default: "1" },
        { name: "query_plan_convert_outer_join_to_inner_join_transitively", path: "/query-plan#query_plan_convert_outer_join_to_inner_join_transitively", default: "1" },
        { name: "query_plan_direct_read_from_text_index", path: "/query-plan#query_plan_direct_read_from_text_index", default: "1" },
        { name: "query_plan_display_internal_aliases", path: "/query-plan#query_plan_display_internal_aliases", default: "0" },
        { name: "query_plan_enable_multithreading_after_window_functions", path: "/query-plan#query_plan_enable_multithreading_after_window_functions", default: "1" },
        { name: "query_plan_enable_optimizations", path: "/query-plan#query_plan_enable_optimizations", default: "1" },
        { name: "query_plan_execute_functions_after_sorting", path: "/query-plan#query_plan_execute_functions_after_sorting", default: "1" },
        { name: "query_plan_filter_push_down", path: "/query-plan#query_plan_filter_push_down", default: "1" },
        { name: "query_plan_filter_push_down_below_limit_by", path: "/query-plan#query_plan_filter_push_down_below_limit_by", default: "1" },
        { name: "query_plan_fuse_filter_into_array_join", path: "/query-plan#query_plan_fuse_filter_into_array_join", default: "1" },
        { name: "query_plan_join_multiway_merge", path: "/query-plan#query_plan_join_multiway_merge", default: "0" },
        { name: "query_plan_join_order_use_interesting_orders", path: "/query-plan#query_plan_join_order_use_interesting_orders", default: "1" },
        { name: "query_plan_join_shard_by_partitions", path: "/query-plan#query_plan_join_shard_by_partitions", default: "0" },
        { name: "query_plan_join_shard_by_pk_ranges", path: "/query-plan#query_plan_join_shard_by_pk_ranges", default: "1" },
        { name: "query_plan_join_swap_table", path: "/query-plan#query_plan_join_swap_table", default: "auto" },
        { name: "query_plan_lazy_materialization_for_join", path: "/query-plan#query_plan_lazy_materialization_for_join", default: "1" },
        { name: "query_plan_lift_up_array_join", path: "/query-plan#query_plan_lift_up_array_join", default: "1" },
        { name: "query_plan_lift_up_union", path: "/query-plan#query_plan_lift_up_union", default: "1" },
        { name: "query_plan_lower_array_join_function", path: "/query-plan#query_plan_lower_array_join_function", default: "1" },
        { name: "query_plan_max_limit_for_join_lazy_indexing", path: "/query-plan#query_plan_max_limit_for_join_lazy_indexing", default: "1000" },
        { name: "query_plan_max_limit_for_lazy_materialization", path: "/query-plan#query_plan_max_limit_for_lazy_materialization", default: "10000" },
        { name: "query_plan_max_limit_for_top_k_optimization", path: "/query-plan#query_plan_max_limit_for_top_k_optimization", default: "1000" },
        { name: "query_plan_max_optimizations_to_apply", path: "/query-plan#query_plan_max_optimizations_to_apply", default: "10000" },
        { name: "query_plan_max_set_size_for_projection_match", path: "/query-plan#query_plan_max_set_size_for_projection_match", default: "10000" },
        { name: "query_plan_max_step_description_length", path: "/query-plan#query_plan_max_step_description_length", default: "500" },
        { name: "query_plan_merge_expression_into_join", path: "/query-plan#query_plan_merge_expression_into_join", default: "1" },
        { name: "query_plan_merge_expressions", path: "/query-plan#query_plan_merge_expressions", default: "1" },
        { name: "query_plan_merge_filter_into_join_condition", path: "/query-plan#query_plan_merge_filter_into_join_condition", default: "1" },
        { name: "query_plan_merge_filters", path: "/query-plan#query_plan_merge_filters", default: "1" },
        { name: "query_plan_min_columns_for_join_lazy_indexing", path: "/query-plan#query_plan_min_columns_for_join_lazy_indexing", default: "3" },
        { name: "query_plan_optimize_count_from_text_index", path: "/query-plan#query_plan_optimize_count_from_text_index", default: "1" },
        { name: "query_plan_optimize_join_order_algorithm", path: "/query-plan#query_plan_optimize_join_order_algorithm", default: "dpsub,greedy" },
        { name: "query_plan_optimize_join_order_conflict_detector", path: "/query-plan#query_plan_optimize_join_order_conflict_detector", default: "c" },
        { name: "query_plan_optimize_join_order_limit", path: "/query-plan#query_plan_optimize_join_order_limit", default: "10" },
        { name: "query_plan_optimize_join_order_max_searched_plans", path: "/query-plan#query_plan_optimize_join_order_max_searched_plans", default: "100000" },
        { name: "query_plan_optimize_join_order_randomize", path: "/query-plan#query_plan_optimize_join_order_randomize", default: "0" },
        { name: "query_plan_optimize_lazy_final", path: "/query-plan#query_plan_optimize_lazy_final", default: "0" },
        { name: "query_plan_optimize_lazy_materialization", path: "/query-plan#query_plan_optimize_lazy_materialization", default: "1" },
        { name: "query_plan_optimize_lazy_materialization_for_file", path: "/query-plan#query_plan_optimize_lazy_materialization_for_file", default: "1" },
        { name: "query_plan_optimize_lazy_materialization_for_object_storage", path: "/query-plan#query_plan_optimize_lazy_materialization_for_object_storage", default: "1" },
        { name: "query_plan_propagate_predicate_across_join", path: "/query-plan#query_plan_propagate_predicate_across_join", default: "1" },
        { name: "query_plan_push_down_limit", path: "/query-plan#query_plan_push_down_limit", default: "1" },
        { name: "query_plan_push_down_limit_below_limit_by", path: "/query-plan#query_plan_push_down_limit_below_limit_by", default: "1" },
        { name: "query_plan_push_down_volume_reducing_functions", path: "/query-plan#query_plan_push_down_volume_reducing_functions", default: "1" },
        { name: "query_plan_push_limit_by_into_sort", path: "/query-plan#query_plan_push_limit_by_into_sort", default: "1" },
        { name: "query_plan_read_in_order_through_join", path: "/query-plan#query_plan_read_in_order_through_join", default: "1" },
        { name: "query_plan_remove_redundant_distinct", path: "/query-plan#query_plan_remove_redundant_distinct", default: "1" },
        { name: "query_plan_remove_redundant_sorting", path: "/query-plan#query_plan_remove_redundant_sorting", default: "1" },
        { name: "query_plan_remove_unused_columns", path: "/query-plan#query_plan_remove_unused_columns", default: "1" },
        { name: "query_plan_remove_unused_joins", path: "/query-plan#query_plan_remove_unused_joins", default: "1" },
        { name: "query_plan_remove_unused_subcolumns", path: "/query-plan#query_plan_remove_unused_subcolumns", default: "1" },
        { name: "query_plan_replace_always_true_filter", path: "/query-plan#query_plan_replace_always_true_filter", default: "1" },
        { name: "query_plan_reuse_storage_ordering_for_window_functions", path: "/query-plan#query_plan_reuse_storage_ordering_for_window_functions", default: "1" },
        { name: "query_plan_short_circuit_constant_false_join", path: "/query-plan#query_plan_short_circuit_constant_false_join", default: "1" },
        { name: "query_plan_split_filter", path: "/query-plan#query_plan_split_filter", default: "1" },
        { name: "query_plan_text_index_add_hint", path: "/query-plan#query_plan_text_index_add_hint", default: "1" },
        { name: "query_plan_top_k_through_array_join", path: "/query-plan#query_plan_top_k_through_array_join", default: "1" },
        { name: "query_plan_top_k_through_join", path: "/query-plan#query_plan_top_k_through_join", default: "1" },
        { name: "query_plan_try_use_vector_search", path: "/query-plan#query_plan_try_use_vector_search", default: "1" },
        { name: "query_plan_use_shuffle_for_order_by_rand", path: "/query-plan#query_plan_use_shuffle_for_order_by_rand", default: "1" }
      ],
      children: []
    },
    {
      label: "query_profiler_*",
      count: 2,
      settings: [
        { name: "query_profiler_cpu_time_period_ns", path: "/query-profiler#query_profiler_cpu_time_period_ns", default: "1000000000" },
        { name: "query_profiler_real_time_period_ns", path: "/query-profiler#query_profiler_real_time_period_ns", default: "1000000000" }
      ],
      children: []
    },
    { label: "read_*", count: 1, settings: [{ name: "read_priority", path: "/read#read_priority", default: "0" }], children: [] },
    {
      label: "read_backoff_*",
      count: 5,
      settings: [
        { name: "read_backoff_max_throughput", path: "/read-backoff#read_backoff_max_throughput", default: "1048576" },
        { name: "read_backoff_min_concurrency", path: "/read-backoff#read_backoff_min_concurrency", default: "1" },
        { name: "read_backoff_min_events", path: "/read-backoff#read_backoff_min_events", default: "2" },
        { name: "read_backoff_min_interval_between_events_ms", path: "/read-backoff#read_backoff_min_interval_between_events_ms", default: "1000" },
        { name: "read_backoff_min_latency_ms", path: "/read-backoff#read_backoff_min_latency_ms", default: "1000" }
      ],
      children: []
    },
    {
      label: "read_from_*",
      count: 4,
      settings: [
        { name: "read_from_distributed_cache_if_exists_otherwise_bypass_cache", path: "/read-from#read_from_distributed_cache_if_exists_otherwise_bypass_cache", default: "0" },
        { name: "read_from_filesystem_cache_if_exists_otherwise_bypass_cache", path: "/read-from#read_from_filesystem_cache_if_exists_otherwise_bypass_cache", default: "0" },
        { name: "read_from_filesystem_cache_if_exists_otherwise_cache_temporarily", path: "/read-from#read_from_filesystem_cache_if_exists_otherwise_cache_temporarily", default: "0" },
        { name: "read_from_page_cache_if_exists_otherwise_bypass_cache", path: "/read-from#read_from_page_cache_if_exists_otherwise_bypass_cache", default: "0" }
      ],
      children: []
    },
    {
      label: "read_in_*",
      count: 5,
      settings: [
        { name: "read_in_order_max_bytes_to_prefetch", path: "/read-in#read_in_order_max_bytes_to_prefetch", default: "134217728" },
        { name: "read_in_order_two_level_merge_threshold", path: "/read-in#read_in_order_two_level_merge_threshold", default: "100" },
        { name: "read_in_order_use_buffering", path: "/read-in#read_in_order_use_buffering", default: "1" },
        { name: "read_in_order_use_virtual_row", path: "/read-in#read_in_order_use_virtual_row", default: "1" },
        { name: "read_in_order_use_virtual_row_per_block", path: "/read-in#read_in_order_use_virtual_row_per_block", default: "0" }
      ],
      children: []
    },
    {
      label: "read_overflow_mode_*",
      count: 2,
      settings: [
        { name: "read_overflow_mode", path: "/read-overflow-mode#read_overflow_mode", default: "throw" },
        { name: "read_overflow_mode_leaf", path: "/read-overflow-mode#read_overflow_mode_leaf", default: "throw" }
      ],
      children: []
    },
    {
      label: "reader_executor_*",
      count: 6,
      settings: [
        { name: "reader_executor_block_size", path: "/reader-executor#reader_executor_block_size", default: "1048576" },
        { name: "reader_executor_max_tail_for_drain", path: "/reader-executor#reader_executor_max_tail_for_drain", default: "1048576" },
        { name: "reader_executor_min_bytes_for_seek", path: "/reader-executor#reader_executor_min_bytes_for_seek", default: "2097152" },
        { name: "reader_executor_plan_look_ahead", path: "/reader-executor#reader_executor_plan_look_ahead", default: "16777216" },
        { name: "reader_executor_use_long_connections", path: "/reader-executor#reader_executor_use_long_connections", default: "0" },
        { name: "reader_executor_window_size", path: "/reader-executor#reader_executor_window_size", default: "8388608" }
      ],
      children: []
    },
    {
      label: "receive_*",
      count: 2,
      settings: [
        { name: "receive_data_timeout_ms", path: "/receive#receive_data_timeout_ms", default: "2000" },
        { name: "receive_timeout", path: "/receive#receive_timeout", default: "300" }
      ],
      children: []
    },
    {
      label: "regexp_dict_*",
      count: 3,
      settings: [
        { name: "regexp_dict_allow_hyperscan", path: "/regexp-dict#regexp_dict_allow_hyperscan", default: "1" },
        { name: "regexp_dict_flag_case_insensitive", path: "/regexp-dict#regexp_dict_flag_case_insensitive", default: "0" },
        { name: "regexp_dict_flag_dotall", path: "/regexp-dict#regexp_dict_flag_dotall", default: "0" }
      ],
      children: []
    },
    {
      label: "remote_filesystem_*",
      count: 2,
      settings: [
        { name: "remote_filesystem_read_method", path: "/remote-filesystem#remote_filesystem_read_method", default: "threadpool" },
        { name: "remote_filesystem_read_prefetch", path: "/remote-filesystem#remote_filesystem_read_prefetch", default: "1" }
      ],
      children: []
    },
    {
      label: "remote_fs_*",
      count: 2,
      settings: [
        { name: "remote_fs_read_backoff_max_tries", path: "/remote-fs#remote_fs_read_backoff_max_tries", default: "5" },
        { name: "remote_fs_read_max_backoff_ms", path: "/remote-fs#remote_fs_read_max_backoff_ms", default: "10000" }
      ],
      children: []
    },
    {
      label: "replace_running_query_*",
      count: 2,
      settings: [
        { name: "replace_running_query", path: "/replace-running-query#replace_running_query", default: "0" },
        { name: "replace_running_query_max_wait_ms", path: "/replace-running-query#replace_running_query_max_wait_ms", default: "5000" }
      ],
      children: []
    },
    {
      label: "restore_replace_*",
      count: 3,
      settings: [
        { name: "restore_replace_external_dictionary_source_to_null", path: "/restore-replace#restore_replace_external_dictionary_source_to_null", default: "0" },
        { name: "restore_replace_external_engines_to_null", path: "/restore-replace#restore_replace_external_engines_to_null", default: "0" },
        { name: "restore_replace_external_table_functions_to_null", path: "/restore-replace#restore_replace_external_table_functions_to_null", default: "0" }
      ],
      children: []
    },
    {
      label: "rewrite_*",
      count: 3,
      settings: [
        { name: "rewrite_count_distinct_if_with_count_distinct_implementation", path: "/rewrite#rewrite_count_distinct_if_with_count_distinct_implementation", default: "0" },
        { name: "rewrite_in_to_join", path: "/rewrite#rewrite_in_to_join", default: "0" },
        { name: "rewrite_intersect_except_distinct_to_join", path: "/rewrite#rewrite_intersect_except_distinct_to_join", default: "1" }
      ],
      children: []
    },
    {
      label: "s3_*",
      count: 20,
      settings: [
        { name: "s3_base", path: "/s3#s3_base", default: '""' },
        { name: "s3_check_objects_after_upload", path: "/s3#s3_check_objects_after_upload", default: "0" },
        { name: "s3_connect_timeout_ms", path: "/s3#s3_connect_timeout_ms", default: "1000" },
        { name: "s3_create_new_file_on_insert", path: "/s3#s3_create_new_file_on_insert", default: "0" },
        { name: "s3_ignore_file_doesnt_exist", path: "/s3#s3_ignore_file_doesnt_exist", default: "0" },
        { name: "s3_list_object_keys_size", path: "/s3#s3_list_object_keys_size", default: "1000" },
        { name: "s3_list_object_parallelism", path: "/s3#s3_list_object_parallelism", default: "16" },
        { name: "s3_min_upload_part_size", path: "/s3#s3_min_upload_part_size", default: "16777216" },
        { name: "s3_path_filter_limit", path: "/s3#s3_path_filter_limit", default: "1000" },
        { name: "s3_request_payer", path: "/s3#s3_request_payer", default: "none" },
        { name: "s3_request_timeout_ms", path: "/s3#s3_request_timeout_ms", default: "30000" },
        { name: "s3_skip_empty_files", path: "/s3#s3_skip_empty_files", default: "1" },
        { name: "s3_skip_hidden_files", path: "/s3#s3_skip_hidden_files", default: "0" },
        { name: "s3_slow_all_threads_after_network_error", path: "/s3#s3_slow_all_threads_after_network_error", default: "1" },
        { name: "s3_strict_upload_part_size", path: "/s3#s3_strict_upload_part_size", default: "0" },
        { name: "s3_throw_on_zero_files_match", path: "/s3#s3_throw_on_zero_files_match", default: "0" },
        { name: "s3_truncate_on_insert", path: "/s3#s3_truncate_on_insert", default: "0" },
        { name: "s3_uri_style", path: "/s3#s3_uri_style", default: "auto" },
        { name: "s3_use_adaptive_timeouts", path: "/s3#s3_use_adaptive_timeouts", default: "1" },
        { name: "s3_use_idempotency_id", path: "/s3#s3_use_idempotency_id", default: "1" }
      ],
      children: []
    },
    {
      label: "s3_allow_*",
      count: 3,
      settings: [
        { name: "s3_allow_multipart_copy", path: "/s3-allow#s3_allow_multipart_copy", default: "1" },
        { name: "s3_allow_parallel_part_upload", path: "/s3-allow#s3_allow_parallel_part_upload", default: "1" },
        { name: "s3_allow_server_credentials_in_user_queries", path: "/s3-allow#s3_allow_server_credentials_in_user_queries", default: "0" }
      ],
      children: []
    },
    {
      label: "s3_max_*",
      count: 11,
      settings: [
        { name: "s3_max_get_burst", path: "/s3-max#s3_max_get_burst", default: "0" },
        { name: "s3_max_get_rps", path: "/s3-max#s3_max_get_rps", default: "0" },
        { name: "s3_max_inflight_parts_for_one_file", path: "/s3-max#s3_max_inflight_parts_for_one_file", default: "20" },
        { name: "s3_max_part_number", path: "/s3-max#s3_max_part_number", default: "10000" },
        { name: "s3_max_put_burst", path: "/s3-max#s3_max_put_burst", default: "0" },
        { name: "s3_max_put_rps", path: "/s3-max#s3_max_put_rps", default: "0" },
        { name: "s3_max_single_operation_copy_size", path: "/s3-max#s3_max_single_operation_copy_size", default: "33554432" },
        { name: "s3_max_single_part_upload_size", path: "/s3-max#s3_max_single_part_upload_size", default: "33554432" },
        { name: "s3_max_single_read_retries", path: "/s3-max#s3_max_single_read_retries", default: "4" },
        { name: "s3_max_unexpected_write_error_retries", path: "/s3-max#s3_max_unexpected_write_error_retries", default: "4" },
        { name: "s3_max_upload_part_size", path: "/s3-max#s3_max_upload_part_size", default: "5368709120" }
      ],
      children: []
    },
    {
      label: "s3_upload_*",
      count: 3,
      settings: [
        { name: "s3_upload_checksum_algorithm", path: "/s3-upload#s3_upload_checksum_algorithm", default: '""' },
        { name: "s3_upload_part_size_multiply_factor", path: "/s3-upload#s3_upload_part_size_multiply_factor", default: "2" },
        { name: "s3_upload_part_size_multiply_parts_count_threshold", path: "/s3-upload#s3_upload_part_size_multiply_parts_count_threshold", default: "500" }
      ],
      children: []
    },
    {
      label: "s3_validate_*",
      count: 2,
      settings: [
        { name: "s3_validate_etag_on_read", path: "/s3-validate#s3_validate_etag_on_read", default: "1" },
        { name: "s3_validate_request_settings", path: "/s3-validate#s3_validate_request_settings", default: "1" }
      ],
      children: []
    },
    {
      label: "s3queue_*",
      count: 4,
      settings: [
        { name: "s3queue_default_zookeeper_path", path: "/s3queue#s3queue_default_zookeeper_path", default: "/clickhouse/s3queue/" },
        { name: "s3queue_enable_logging_to_s3queue_log", path: "/s3queue#s3queue_enable_logging_to_s3queue_log", default: "0" },
        { name: "s3queue_keeper_fault_injection_probability", path: "/s3queue#s3queue_keeper_fault_injection_probability", default: "0" },
        { name: "s3queue_migrate_old_metadata_to_buckets", path: "/s3queue#s3queue_migrate_old_metadata_to_buckets", default: "0" }
      ],
      children: []
    },
    {
      label: "schema_inference_*",
      count: 6,
      settings: [
        { name: "schema_inference_cache_require_modification_time_for_url", path: "/schema-inference#schema_inference_cache_require_modification_time_for_url", default: "1" },
        { name: "schema_inference_use_cache_for_azure", path: "/schema-inference#schema_inference_use_cache_for_azure", default: "1" },
        { name: "schema_inference_use_cache_for_file", path: "/schema-inference#schema_inference_use_cache_for_file", default: "1" },
        { name: "schema_inference_use_cache_for_hdfs", path: "/schema-inference#schema_inference_use_cache_for_hdfs", default: "1" },
        { name: "schema_inference_use_cache_for_s3", path: "/schema-inference#schema_inference_use_cache_for_s3", default: "1" },
        { name: "schema_inference_use_cache_for_url", path: "/schema-inference#schema_inference_use_cache_for_url", default: "1" }
      ],
      children: []
    },
    {
      label: "send_*",
      count: 4,
      settings: [
        { name: "send_profile_events", path: "/send#send_profile_events", default: "1" },
        { name: "send_progress_in_http_headers", path: "/send#send_progress_in_http_headers", default: "0" },
        { name: "send_table_structure_on_insert_with_inline_data", path: "/send#send_table_structure_on_insert_with_inline_data", default: "1" },
        { name: "send_timeout", path: "/send#send_timeout", default: "300" }
      ],
      children: []
    },
    {
      label: "send_logs_*",
      count: 2,
      settings: [
        { name: "send_logs_level", path: "/send-logs#send_logs_level", default: "fatal" },
        { name: "send_logs_source_regexp", path: "/send-logs#send_logs_source_regexp", default: '""' }
      ],
      children: []
    },
    { label: "serialize_*", count: 1, settings: [{ name: "serialize_query_plan", path: "/serialize#serialize_query_plan", default: "0" }], children: [] },
    {
      label: "shared_merge_*",
      count: 5,
      settings: [
        { name: "shared_merge_tree_max_replica_delay_for_sequential_consistency", path: "/shared-merge#shared_merge_tree_max_replica_delay_for_sequential_consistency", default: "0" },
        {
          name: "shared_merge_tree_sequential_consistency_initial_parts_update_backoff_ms",
          path: "/shared-merge#shared_merge_tree_sequential_consistency_initial_parts_update_backoff_ms",
          default: "50"
        },
        { name: "shared_merge_tree_sequential_consistency_max_parts_update_backoff_ms", path: "/shared-merge#shared_merge_tree_sequential_consistency_max_parts_update_backoff_ms", default: "1000" },
        { name: "shared_merge_tree_sequential_consistency_parts_update_max_retries", path: "/shared-merge#shared_merge_tree_sequential_consistency_parts_update_max_retries", default: "10" },
        { name: "shared_merge_tree_sync_parts_on_partition_operations", path: "/shared-merge#shared_merge_tree_sync_parts_on_partition_operations", default: "1" }
      ],
      children: []
    },
    {
      label: "short_circuit_function_evaluation_*",
      count: 4,
      settings: [
        { name: "short_circuit_function_evaluation", path: "/short-circuit-function-evaluation#short_circuit_function_evaluation", default: "enable" },
        { name: "short_circuit_function_evaluation_for_nulls", path: "/short-circuit-function-evaluation#short_circuit_function_evaluation_for_nulls", default: "1" },
        { name: "short_circuit_function_evaluation_for_nulls_threshold", path: "/short-circuit-function-evaluation#short_circuit_function_evaluation_for_nulls_threshold", default: "1" },
        { name: "short_circuit_function_evaluation_reorder_arguments", path: "/short-circuit-function-evaluation#short_circuit_function_evaluation_reorder_arguments", default: "1" }
      ],
      children: []
    },
    {
      label: "show_*",
      count: 4,
      settings: [
        { name: "show_data_lake_catalogs_in_system_tables", path: "/show#show_data_lake_catalogs_in_system_tables", default: "0" },
        { name: "show_processlist_include_internal", path: "/show#show_processlist_include_internal", default: "1" },
        { name: "show_remote_databases_in_system_tables", path: "/show#show_remote_databases_in_system_tables", default: "1" },
        { name: "show_table_uuid_in_table_create_query_if_not_nil", path: "/show#show_table_uuid_in_table_create_query_if_not_nil", default: "0" }
      ],
      children: []
    },
    {
      label: "shrink_over_*",
      count: 2,
      settings: [
        { name: "shrink_over_allocated_columns_min_waste_bytes", path: "/shrink-over#shrink_over_allocated_columns_min_waste_bytes", default: "16777216" },
        { name: "shrink_over_allocated_columns_min_waste_ratio", path: "/shrink-over#shrink_over_allocated_columns_min_waste_ratio", default: "1" }
      ],
      children: []
    },
    {
      label: "skip_unavailable_shards_*",
      count: 2,
      settings: [
        { name: "skip_unavailable_shards", path: "/skip-unavailable-shards#skip_unavailable_shards", default: "0" },
        { name: "skip_unavailable_shards_mode", path: "/skip-unavailable-shards#skip_unavailable_shards_mode", default: "unavailable_or_table_missing" }
      ],
      children: []
    },
    {
      label: "sleep_in_*",
      count: 2,
      settings: [
        { name: "sleep_in_send_data_ms", path: "/sleep-in#sleep_in_send_data_ms", default: "0" },
        { name: "sleep_in_send_tables_status_ms", path: "/sleep-in#sleep_in_send_tables_status_ms", default: "0" }
      ],
      children: []
    },
    {
      label: "split_*",
      count: 2,
      settings: [
        { name: "split_intersecting_parts_ranges_into_layers_final", path: "/split#split_intersecting_parts_ranges_into_layers_final", default: "1" },
        { name: "split_parts_ranges_into_intersecting_and_non_intersecting_final", path: "/split#split_parts_ranges_into_intersecting_and_non_intersecting_final", default: "1" }
      ],
      children: []
    },
    {
      label: "storage_*",
      count: 2,
      settings: [
        { name: "storage_file_read_method", path: "/storage#storage_file_read_method", default: "pread" },
        { name: "storage_system_stack_trace_pipe_read_timeout_ms", path: "/storage#storage_system_stack_trace_pipe_read_timeout_ms", default: "100" }
      ],
      children: []
    },
    {
      label: "stream_*",
      count: 2,
      settings: [
        { name: "stream_flush_interval_ms", path: "/stream#stream_flush_interval_ms", default: "7500" },
        { name: "stream_poll_timeout_ms", path: "/stream#stream_poll_timeout_ms", default: "500" }
      ],
      children: []
    },
    {
      label: "stream_like_*",
      count: 2,
      settings: [
        { name: "stream_like_engine_allow_direct_select", path: "/stream-like#stream_like_engine_allow_direct_select", default: "0" },
        { name: "stream_like_engine_insert_queue", path: "/stream-like#stream_like_engine_insert_queue", default: '""' }
      ],
      children: []
    },
    {
      label: "system_*",
      count: 2,
      settings: [
        { name: "system_events_show_zero_values", path: "/system#system_events_show_zero_values", default: "0" },
        { name: "system_metric_log_show_zero_values_in_histograms", path: "/system#system_metric_log_show_zero_values_in_histograms", default: "0" }
      ],
      children: []
    },
    {
      label: "table_*",
      count: 2,
      settings: [
        { name: "table_engine_read_through_distributed_cache", path: "/table#table_engine_read_through_distributed_cache", default: "auto" },
        { name: "table_function_remote_max_addresses", path: "/table#table_function_remote_max_addresses", default: "1000" }
      ],
      children: []
    },
    {
      label: "temporary_files_*",
      count: 2,
      settings: [
        { name: "temporary_files_buffer_size", path: "/temporary-files#temporary_files_buffer_size", default: "1048576" },
        { name: "temporary_files_codec", path: "/temporary-files#temporary_files_codec", default: "LZ4" }
      ],
      children: []
    },
    {
      label: "text_index_*",
      count: 5,
      settings: [
        { name: "text_index_hint_max_selectivity", path: "/text-index#text_index_hint_max_selectivity", default: "0.2" },
        { name: "text_index_like_max_postings_to_read", path: "/text-index#text_index_like_max_postings_to_read", default: "50" },
        { name: "text_index_like_min_pattern_length", path: "/text-index#text_index_like_min_pattern_length", default: "4" },
        { name: "text_index_posting_list_apply_mode", path: "/text-index#text_index_posting_list_apply_mode", default: "lazy" },
        { name: "text_index_postings_intersection_algorithm", path: "/text-index#text_index_postings_intersection_algorithm", default: "auto" }
      ],
      children: []
    },
    {
      label: "throw_on_*",
      count: 5,
      settings: [
        { name: "throw_on_error_from_cache_on_write_operations", path: "/throw-on#throw_on_error_from_cache_on_write_operations", default: "0" },
        { name: "throw_on_hive_partitioning_resolution_failure", path: "/throw-on#throw_on_hive_partitioning_resolution_failure", default: "1" },
        { name: "throw_on_max_partitions_per_insert_block", path: "/throw-on#throw_on_max_partitions_per_insert_block", default: "1" },
        { name: "throw_on_unknown_storage_setting", path: "/throw-on#throw_on_unknown_storage_setting", default: "1" },
        { name: "throw_on_unsupported_query_inside_transaction", path: "/throw-on#throw_on_unsupported_query_inside_transaction", default: "1" }
      ],
      children: []
    },
    {
      label: "timeout_overflow_mode_*",
      count: 2,
      settings: [
        { name: "timeout_overflow_mode", path: "/timeout-overflow-mode#timeout_overflow_mode", default: "throw" },
        { name: "timeout_overflow_mode_leaf", path: "/timeout-overflow-mode#timeout_overflow_mode_leaf", default: "throw" }
      ],
      children: []
    },
    {
      label: "totals_*",
      count: 2,
      settings: [
        { name: "totals_auto_threshold", path: "/totals#totals_auto_threshold", default: "0.5" },
        { name: "totals_mode", path: "/totals#totals_mode", default: "after_having_exclusive" }
      ],
      children: []
    },
    {
      label: "trace_profile_events_*",
      count: 2,
      settings: [
        { name: "trace_profile_events", path: "/trace-profile-events#trace_profile_events", default: "0" },
        { name: "trace_profile_events_list", path: "/trace-profile-events#trace_profile_events_list", default: '""' }
      ],
      children: []
    },
    {
      label: "unique_key_*",
      count: 2,
      settings: [
        { name: "unique_key_max_encoded_size", path: "/unique-key#unique_key_max_encoded_size", default: "256" },
        { name: "unique_key_probe_implementation", path: "/unique-key#unique_key_probe_implementation", default: "auto" }
      ],
      children: []
    },
    {
      label: "update_*",
      count: 2,
      settings: [
        { name: "update_parallel_mode", path: "/update#update_parallel_mode", default: "auto" },
        { name: "update_sequential_consistency", path: "/update#update_sequential_consistency", default: "1" }
      ],
      children: []
    },
    {
      label: "url_*",
      count: 2,
      settings: [
        { name: "url_base", path: "/url#url_base", default: '""' },
        { name: "url_wildcard_max_directories_to_read", path: "/url#url_wildcard_max_directories_to_read", default: "100000" }
      ],
      children: []
    },
    {
      label: "use_*",
      count: 30,
      settings: [
        { name: "use_aggregation_memory_tracker", path: "/use#use_aggregation_memory_tracker", default: "1" },
        { name: "use_ai_call_result_cache", path: "/use#use_ai_call_result_cache", default: "1" },
        { name: "use_async_executor_for_materialized_views", path: "/use#use_async_executor_for_materialized_views", default: "0" },
        { name: "use_cache_for_count_from_files", path: "/use#use_cache_for_count_from_files", default: "1" },
        { name: "use_client_time_zone", path: "/use#use_client_time_zone", default: "0" },
        { name: "use_columns_cache", path: "/use#use_columns_cache", default: "0" },
        { name: "use_concurrency_control", path: "/use#use_concurrency_control", default: "1" },
        { name: "use_concurrency_control_for_indexes", path: "/use#use_concurrency_control_for_indexes", default: "1" },
        { name: "use_concurrency_control_for_max_threads", path: "/use#use_concurrency_control_for_max_threads", default: "1" },
        { name: "use_constant_folding_in_index_analysis", path: "/use#use_constant_folding_in_index_analysis", default: "0" },
        { name: "use_datalake_metadata_statistics", path: "/use#use_datalake_metadata_statistics", default: "1" },
        { name: "use_hash_table_stats_for_join_reordering", path: "/use#use_hash_table_stats_for_join_reordering", default: "1" },
        { name: "use_hedged_requests", path: "/use#use_hedged_requests", default: "1" },
        { name: "use_hive_partitioning", path: "/use#use_hive_partitioning", default: "1" },
        { name: "use_indexes_refiner_in_read_pools", path: "/use#use_indexes_refiner_in_read_pools", default: "0" },
        { name: "use_join_disjunctions_push_down", path: "/use#use_join_disjunctions_push_down", default: "1" },
        { name: "use_join_runtime_filters_for_iceberg_pruning", path: "/use#use_join_runtime_filters_for_iceberg_pruning", default: "1" },
        { name: "use_legacy_to_time", path: "/use#use_legacy_to_time", default: "0" },
        { name: "use_lightweight_primary_key_index_analysis", path: "/use#use_lightweight_primary_key_index_analysis", default: "1" },
        { name: "use_lz4_library_decompression", path: "/use#use_lz4_library_decompression", default: "0" },
        { name: "use_native_gcs", path: "/use#use_native_gcs", default: "0" },
        { name: "use_parquet_metadata_cache", path: "/use#use_parquet_metadata_cache", default: "1" },
        { name: "use_primary_key", path: "/use#use_primary_key", default: "1" },
        { name: "use_reader_executor", path: "/use#use_reader_executor", default: "0" },
        { name: "use_roaring_bitmap_iceberg_positional_deletes", path: "/use#use_roaring_bitmap_iceberg_positional_deletes", default: "0" },
        { name: "use_streaming_marks_compression", path: "/use#use_streaming_marks_compression", default: "0" },
        { name: "use_strict_insert_block_limits", path: "/use#use_strict_insert_block_limits", default: "0" },
        { name: "use_structure_from_insertion_table_in_table_functions", path: "/use#use_structure_from_insertion_table_in_table_functions", default: "2" },
        { name: "use_uncompressed_cache", path: "/use#use_uncompressed_cache", default: "0" },
        { name: "use_with_fill_by_sorting_prefix", path: "/use#use_with_fill_by_sorting_prefix", default: "1" }
      ],
      children: []
    },
    {
      label: "use_iceberg_*",
      count: 5,
      settings: [
        { name: "use_iceberg_manifest_list_partition_pruning", path: "/use-iceberg#use_iceberg_manifest_list_partition_pruning", default: "1" },
        { name: "use_iceberg_metadata_files_cache", path: "/use-iceberg#use_iceberg_metadata_files_cache", default: "1" },
        { name: "use_iceberg_partition_pruning", path: "/use-iceberg#use_iceberg_partition_pruning", default: "1" },
        { name: "use_iceberg_table_statistics_ndv", path: "/use-iceberg#use_iceberg_table_statistics_ndv", default: "1" },
        { name: "use_iceberg_top_k_file_pruning", path: "/use-iceberg#use_iceberg_top_k_file_pruning", default: "1" }
      ],
      children: []
    },
    {
      label: "use_index_for_in_with_subqueries_*",
      count: 2,
      settings: [
        { name: "use_index_for_in_with_subqueries", path: "/use-index-for-in-with-subqueries#use_index_for_in_with_subqueries", default: "1" },
        { name: "use_index_for_in_with_subqueries_max_values", path: "/use-index-for-in-with-subqueries#use_index_for_in_with_subqueries_max_values", default: "0" }
      ],
      children: []
    },
    {
      label: "use_page_*",
      count: 5,
      settings: [
        { name: "use_page_cache_for_disks_without_file_cache", path: "/use-page#use_page_cache_for_disks_without_file_cache", default: "0" },
        { name: "use_page_cache_for_local_disks", path: "/use-page#use_page_cache_for_local_disks", default: "0" },
        { name: "use_page_cache_for_object_storage", path: "/use-page#use_page_cache_for_object_storage", default: "1" },
        { name: "use_page_cache_lookahead_for_text_index", path: "/use-page#use_page_cache_lookahead_for_text_index", default: "0" },
        { name: "use_page_cache_with_distributed_cache", path: "/use-page#use_page_cache_with_distributed_cache", default: "0" }
      ],
      children: []
    },
    {
      label: "use_paimon_*",
      count: 2,
      settings: [
        { name: "use_paimon_metadata_files_cache", path: "/use-paimon#use_paimon_metadata_files_cache", default: "0" },
        { name: "use_paimon_partition_pruning", path: "/use-paimon#use_paimon_partition_pruning", default: "0" }
      ],
      children: []
    },
    {
      label: "use_partition_*",
      count: 2,
      settings: [
        { name: "use_partition_minmax_for_primary_key_pruning", path: "/use-partition#use_partition_minmax_for_primary_key_pruning", default: "1" },
        { name: "use_partition_pruning", path: "/use-partition#use_partition_pruning", default: "1" }
      ],
      children: []
    },
    {
      label: "use_query_*",
      count: 4,
      settings: [
        { name: "use_query_cache", path: "/use-query#use_query_cache", default: "0" },
        { name: "use_query_condition_cache", path: "/use-query#use_query_condition_cache", default: "1" },
        { name: "use_query_condition_cache_for_time_conditions", path: "/use-query#use_query_condition_cache_for_time_conditions", default: "0" },
        { name: "use_query_condition_cache_for_top_k", path: "/use-query#use_query_condition_cache_for_top_k", default: "1" }
      ],
      children: []
    },
    {
      label: "use_skip_indexes_*",
      count: 7,
      settings: [
        { name: "use_skip_indexes", path: "/use-skip-indexes#use_skip_indexes", default: "1" },
        { name: "use_skip_indexes_for_disjunctions", path: "/use-skip-indexes#use_skip_indexes_for_disjunctions", default: "1" },
        { name: "use_skip_indexes_for_disjunctions_max_rpn_elements", path: "/use-skip-indexes#use_skip_indexes_for_disjunctions_max_rpn_elements", default: "128" },
        { name: "use_skip_indexes_for_top_k", path: "/use-skip-indexes#use_skip_indexes_for_top_k", default: "1" },
        { name: "use_skip_indexes_if_final", path: "/use-skip-indexes#use_skip_indexes_if_final", default: "1" },
        { name: "use_skip_indexes_if_final_exact_mode", path: "/use-skip-indexes#use_skip_indexes_if_final_exact_mode", default: "1" },
        { name: "use_skip_indexes_on_data_read", path: "/use-skip-indexes#use_skip_indexes_on_data_read", default: "1" }
      ],
      children: []
    },
    {
      label: "use_statistics_*",
      count: 4,
      settings: [
        { name: "use_statistics", path: "/use-statistics#use_statistics", default: "1" },
        { name: "use_statistics_for_min_max_aggregation", path: "/use-statistics#use_statistics_for_min_max_aggregation", default: "1" },
        { name: "use_statistics_for_part_pruning", path: "/use-statistics#use_statistics_for_part_pruning", default: "1" },
        { name: "use_statistics_for_sum_avg_aggregation", path: "/use-statistics#use_statistics_for_sum_avg_aggregation", default: "1" }
      ],
      children: []
    },
    {
      label: "use_text_*",
      count: 6,
      settings: [
        { name: "use_text_index_header_cache", path: "/use-text#use_text_index_header_cache", default: "1" },
        { name: "use_text_index_like_evaluation_by_dictionary_scan", path: "/use-text#use_text_index_like_evaluation_by_dictionary_scan", default: "1" },
        { name: "use_text_index_negative_tokens_cache", path: "/use-text#use_text_index_negative_tokens_cache", default: "1" },
        { name: "use_text_index_pattern_bypass_cache", path: "/use-text#use_text_index_pattern_bypass_cache", default: "1" },
        { name: "use_text_index_postings_cache", path: "/use-text#use_text_index_postings_cache", default: "1" },
        { name: "use_text_index_tokens_cache", path: "/use-text#use_text_index_tokens_cache", default: "1" }
      ],
      children: []
    },
    {
      label: "use_top_k_dynamic_filtering_*",
      count: 3,
      settings: [
        { name: "use_top_k_dynamic_filtering", path: "/use-top-k-dynamic-filtering#use_top_k_dynamic_filtering", default: "1" },
        { name: "use_top_k_dynamic_filtering_for_single_string_sort_column", path: "/use-top-k-dynamic-filtering#use_top_k_dynamic_filtering_for_single_string_sort_column", default: "1" },
        { name: "use_top_k_dynamic_filtering_for_variable_length_types", path: "/use-top-k-dynamic-filtering#use_top_k_dynamic_filtering_for_variable_length_types", default: "0" }
      ],
      children: []
    },
    {
      label: "use_variant_*",
      count: 2,
      settings: [
        { name: "use_variant_as_common_type", path: "/use-variant#use_variant_as_common_type", default: "1" },
        { name: "use_variant_default_implementation_for_comparisons", path: "/use-variant#use_variant_default_implementation_for_comparisons", default: "1" }
      ],
      children: []
    },
    {
      label: "validate_*",
      count: 3,
      settings: [
        { name: "validate_enum_literals_in_operators", path: "/validate#validate_enum_literals_in_operators", default: "0" },
        { name: "validate_group_by_all_key_types", path: "/validate#validate_group_by_all_key_types", default: "1" },
        { name: "validate_polygons", path: "/validate#validate_polygons", default: "1" }
      ],
      children: []
    },
    {
      label: "vector_search_*",
      count: 5,
      settings: [
        { name: "vector_search_filter_strategy", path: "/vector-search#vector_search_filter_strategy", default: "auto" },
        { name: "vector_search_index_fetch_multiplier", path: "/vector-search#vector_search_index_fetch_multiplier", default: "1" },
        { name: "vector_search_quantized_codes_with_rescoring", path: "/vector-search#vector_search_quantized_codes_with_rescoring", default: "1" },
        { name: "vector_search_use_quantized_codes", path: "/vector-search#vector_search_use_quantized_codes", default: "0" },
        { name: "vector_search_with_rescoring", path: "/vector-search#vector_search_with_rescoring", default: "0" }
      ],
      children: []
    },
    {
      label: "wait_for_*",
      count: 3,
      settings: [
        { name: "wait_for_async_insert", path: "/wait-for#wait_for_async_insert", default: "1" },
        { name: "wait_for_async_insert_timeout", path: "/wait-for#wait_for_async_insert_timeout", default: "120" },
        { name: "wait_for_part_commit_in_dependent_materialized_views", path: "/wait-for#wait_for_part_commit_in_dependent_materialized_views", default: "0" }
      ],
      children: []
    },
    {
      label: "webassembly_udf_*",
      count: 5,
      settings: [
        { name: "webassembly_udf_input_split_memory_ratio", path: "/webassembly-udf#webassembly_udf_input_split_memory_ratio", default: "0.5" },
        { name: "webassembly_udf_max_fuel", path: "/webassembly-udf#webassembly_udf_max_fuel", default: "100000" },
        { name: "webassembly_udf_max_input_block_size", path: "/webassembly-udf#webassembly_udf_max_input_block_size", default: "0" },
        { name: "webassembly_udf_max_instances", path: "/webassembly-udf#webassembly_udf_max_instances", default: "32" },
        { name: "webassembly_udf_max_memory", path: "/webassembly-udf#webassembly_udf_max_memory", default: "134217728" }
      ],
      children: []
    },
    {
      label: "weight_lowering_*",
      count: 4,
      settings: [
        { name: "weight_lowering_age_seconds", path: "/weight-lowering#weight_lowering_age_seconds", default: "0" },
        { name: "weight_lowering_cpu_seconds", path: "/weight-lowering#weight_lowering_cpu_seconds", default: "0" },
        { name: "weight_lowering_factor", path: "/weight-lowering#weight_lowering_factor", default: "1" },
        { name: "weight_lowering_io_bytes", path: "/weight-lowering#weight_lowering_io_bytes", default: "0" }
      ],
      children: []
    },
    {
      label: "write_through_distributed_cache_*",
      count: 2,
      settings: [
        { name: "write_through_distributed_cache_buffer_size", path: "/write-through-distributed-cache#write_through_distributed_cache_buffer_size", default: "0" },
        { name: "write_through_distributed_cache_skip_object_storage_write", path: "/write-through-distributed-cache#write_through_distributed_cache_skip_object_storage_write", default: "0" }
      ],
      children: []
    },
    {
      label: "Autres",
      count: 171,
      settings: [
        { name: "adaptive_aggregator_combine_rows", path: "/other#adaptive_aggregator_combine_rows", default: "1" },
        { name: "adaptive_aggregator_disable_thaw", path: "/other#adaptive_aggregator_disable_thaw", default: "0" },
        { name: "adaptive_aggregator_freeze_threshold", path: "/other#adaptive_aggregator_freeze_threshold", default: "16384" },
        { name: "adaptive_aggregator_freeze_threshold_bytes", path: "/other#adaptive_aggregator_freeze_threshold_bytes", default: "4194304" },
        { name: "add_http_cors_header", path: "/other#add_http_cors_header", default: "0" },
        { name: "analyze_index_with_multiple_key_columns_per_condition", path: "/other#analyze_index_with_multiple_key_columns_per_condition", default: "1" },
        { name: "analyze_index_with_space_filling_curves", path: "/other#analyze_index_with_space_filling_curves", default: "1" },
        { name: "analyzer_inline_views", path: "/other#analyzer_inline_views", default: "0" },
        { name: "anti_join_include_columns_from_both_sides", path: "/other#anti_join_include_columns_from_both_sides", default: "1" },
        { name: "any_join_distinct_right_table_keys", path: "/other#any_join_distinct_right_table_keys", default: "0" },
        { name: "archive_adaptive_buffer_max_size_bytes", path: "/other#archive_adaptive_buffer_max_size_bytes", default: "8388608" },
        { name: "array_count_legacy_uint32_result", path: "/other#array_count_legacy_uint32_result", default: "0" },
        { name: "arrow_flight_request_descriptor_type", path: "/other#arrow_flight_request_descriptor_type", default: "path" },
        { name: "arrow_flight_request_timeout_sec", path: "/other#arrow_flight_request_timeout_sec", default: "300" },
        { name: "backup_s3_expired_token_retry_timeout_ms", path: "/other#backup_s3_expired_token_retry_timeout_ms", default: "120000" },
        { name: "backup_slow_all_threads_after_retryable_s3_error", path: "/other#backup_slow_all_threads_after_retryable_s3_error", default: "0" },
        { name: "cache_warmer_threads", path: "/other#cache_warmer_threads", default: "4" },
        { name: "calculate_text_stack_trace", path: "/other#calculate_text_stack_trace", default: "1" },
        { name: "cancel_http_readonly_queries_on_client_close", path: "/other#cancel_http_readonly_queries_on_client_close", default: "0" },
        { name: "cascades_aggregation_pushdown", path: "/other#cascades_aggregation_pushdown", default: "1" },
        { name: "checksum_on_read", path: "/other#checksum_on_read", default: "1" },
        { name: "compression", path: "/other#compression", default: '""' },
        { name: "connection_pool_max_wait_ms", path: "/other#connection_pool_max_wait_ms", default: "0" },
        { name: "connections_with_failover_max_tries", path: "/other#connections_with_failover_max_tries", default: "3" },
        { name: "convert_query_to_cnf", path: "/other#convert_query_to_cnf", default: "0" },
        { name: "count_matches_stop_at_empty_match", path: "/other#count_matches_stop_at_empty_match", default: "0" },
        { name: "cross_to_inner_join_rewrite", path: "/other#cross_to_inner_join_rewrite", default: "1" },
        { name: "data_type_default_nullable", path: "/other#data_type_default_nullable", default: "0" },
        { name: "decimal_check_overflow", path: "/other#decimal_check_overflow", default: "1" },
        { name: "deduplicate_blocks_in_dependent_materialized_views", path: "/other#deduplicate_blocks_in_dependent_materialized_views", default: "1" },
        { name: "defer_partition_pruning_after_final", path: "/other#defer_partition_pruning_after_final", default: "1" },
        { name: "describe_compact_output", path: "/other#describe_compact_output", default: "0" },
        { name: "dialect", path: "/other#dialect", default: "clickhouse" },
        { name: "discard_query_data", path: "/other#discard_query_data", default: "0" },
        { name: "distinct_overflow_mode", path: "/other#distinct_overflow_mode", default: "throw" },
        { name: "do_not_merge_across_partitions_select_final", path: "/other#do_not_merge_across_partitions_select_final", default: "0" },
        { name: "drop_partition_removes_parts_immediately", path: "/other#drop_partition_removes_parts_immediately", default: "0" },
        { name: "dynamic_throw_on_type_mismatch", path: "/other#dynamic_throw_on_type_mismatch", default: "1" },
        { name: "enforce_strict_identifier_format", path: "/other#enforce_strict_identifier_format", default: "0" },
        { name: "engine_url_skip_empty_files", path: "/other#engine_url_skip_empty_files", default: "0" },
        { name: "exact_rows_before_limit", path: "/other#exact_rows_before_limit", default: "0" },
        { name: "except_default_mode", path: "/other#except_default_mode", default: "ALL" },
        { name: "exclude_materialize_skip_indexes_on_insert", path: "/other#exclude_materialize_skip_indexes_on_insert", default: '""' },
        { name: "exclude_materialize_statistics_on_insert", path: "/other#exclude_materialize_statistics_on_insert", default: '""' },
        { name: "execute_exists_as_scalar_subquery", path: "/other#execute_exists_as_scalar_subquery", default: "1" },
        { name: "explain_query_plan_default", path: "/other#explain_query_plan_default", default: "pretty" },
        { name: "explain_syntax_single_record", path: "/other#explain_syntax_single_record", default: "1" },
        { name: "extract_key_value_pairs_max_pairs_per_row", path: "/other#extract_key_value_pairs_max_pairs_per_row", default: "1000" },
        { name: "extremes", path: "/other#extremes", default: "0" },
        { name: "fallback_to_stale_replicas_for_distributed_queries", path: "/other#fallback_to_stale_replicas_for_distributed_queries", default: "1" },
        { name: "file_like_engine_default_partition_strategy", path: "/other#file_like_engine_default_partition_strategy", default: "hive" },
        { name: "filesystem_prefetches_limit", path: "/other#filesystem_prefetches_limit", default: "200" },
        { name: "filter", path: "/other#filter", default: '""' },
        { name: "final", path: "/other#final", default: "0" },
        { name: "finalize_projection_parts_synchronously", path: "/other#finalize_projection_parts_synchronously", default: "0" },
        { name: "flatten_nested", path: "/other#flatten_nested", default: "1" },
        { name: "format", path: "/other#format", default: '""' },
        { name: "framing_output_format", path: "/other#framing_output_format", default: "None" },
        { name: "fsync_metadata", path: "/other#fsync_metadata", default: "1" },
        { name: "functions_h3_default_if_invalid", path: "/other#functions_h3_default_if_invalid", default: "0" },
        { name: "geo_distance_returns_float64_on_float64_arguments", path: "/other#geo_distance_returns_float64_on_float64_arguments", default: "1" },
        { name: "geotoh3_argument_order", path: "/other#geotoh3_argument_order", default: "lat_lon" },
        { name: "get_zookeeper_lock_acquire_timeout_ms", path: "/other#get_zookeeper_lock_acquire_timeout_ms", default: "120000" },
        { name: "glob_expansion_max_elements", path: "/other#glob_expansion_max_elements", default: "1000" },
        { name: "h3togeo_lon_lat_result_order", path: "/other#h3togeo_lon_lat_result_order", default: "0" },
        { name: "handshake_timeout_ms", path: "/other#handshake_timeout_ms", default: "10000" },
        { name: "hash_join_layout", path: "/other#hash_join_layout", default: "auto" },
        { name: "hedged_connection_timeout_ms", path: "/other#hedged_connection_timeout_ms", default: "50" },
        { name: "highlight_max_matches_per_row", path: "/other#highlight_max_matches_per_row", default: "10000" },
        { name: "hnsw_candidate_list_size_for_search", path: "/other#hnsw_candidate_list_size_for_search", default: "256" },
        { name: "hsts_max_age", path: "/other#hsts_max_age", default: "0" },
        { name: "idle_connection_timeout", path: "/other#idle_connection_timeout", default: "3600" },
        { name: "inject_random_order_for_select_without_order_by", path: "/other#inject_random_order_for_select_without_order_by", default: "0" },
        { name: "input_format", path: "/other#input_format", default: '""' },
        { name: "interactive_delay", path: "/other#interactive_delay", default: "100000" },
        { name: "intersect_default_mode", path: "/other#intersect_default_mode", default: "ALL" },
        { name: "json_extract_named_tuples_as_objects", path: "/other#json_extract_named_tuples_as_objects", default: "0" },
        { name: "json_extract_use_cast_string_to_date_time_mode", path: "/other#json_extract_use_cast_string_to_date_time_mode", default: "1" },
        { name: "json_use_optimized_type_conversion", path: "/other#json_use_optimized_type_conversion", default: "1" },
        { name: "kill_throw_if_noop", path: "/other#kill_throw_if_noop", default: "1" },
        { name: "least_greatest_legacy_null_behavior", path: "/other#least_greatest_legacy_null_behavior", default: "0" },
        { name: "legacy_array_join_function_nondeterministic_evaluation", path: "/other#legacy_array_join_function_nondeterministic_evaluation", default: "0" },
        { name: "legacy_column_name_of_tuple_literal", path: "/other#legacy_column_name_of_tuple_literal", default: "0" },
        { name: "legacy_join_size_limits_trigger_spilling", path: "/other#legacy_join_size_limits_trigger_spilling", default: "0" },
        { name: "limit", path: "/other#limit", default: "0" },
        { name: "load_marks_asynchronously", path: "/other#load_marks_asynchronously", default: "1" },
        { name: "lock_acquire_timeout", path: "/other#lock_acquire_timeout", default: "120" },
        { name: "low_priority_query_wait_time_ms", path: "/other#low_priority_query_wait_time_ms", default: "1000" },
        { name: "make_distributed_plan", path: "/other#make_distributed_plan", default: "0" },
        { name: "merge_table_max_tables_to_look_for_schema_inference", path: "/other#merge_table_max_tables_to_look_for_schema_inference", default: "1000" },
        { name: "mongodb_throw_on_unsupported_query", path: "/other#mongodb_throw_on_unsupported_query", default: "1" },
        { name: "multiple_joins_try_to_keep_original_names", path: "/other#multiple_joins_try_to_keep_original_names", default: "0" },
        { name: "normalize_function_names", path: "/other#normalize_function_names", default: "1" },
        { name: "obfuscate_seed", path: "/other#obfuscate_seed", default: '""' },
        { name: "offset", path: "/other#offset", default: "0" },
        { name: "order", path: "/other#order", default: '""' },
        { name: "output_format", path: "/other#output_format", default: '""' },
        { name: "page", path: "/other#page", default: "0" },
        { name: "paimon_target_snapshot_id", path: "/other#paimon_target_snapshot_id", default: "-1" },
        { name: "parallelize_output_from_storages", path: "/other#parallelize_output_from_storages", default: "1" },
        { name: "partial_result_on_first_cancel", path: "/other#partial_result_on_first_cancel", default: "0" },
        { name: "per_part_index_stats", path: "/other#per_part_index_stats", default: "0" },
        { name: "poll_interval", path: "/other#poll_interval", default: "10" },
        { name: "polyglot_dialect", path: "/other#polyglot_dialect", default: '""' },
        { name: "postgresql_fault_injection_probability", path: "/other#postgresql_fault_injection_probability", default: "0" },
        { name: "predicate_statistics_sample_rate", path: "/other#predicate_statistics_sample_rate", default: "0" },
        { name: "prefetch_buffer_size", path: "/other#prefetch_buffer_size", default: "1048576" },
        { name: "print_pretty_type_names", path: "/other#print_pretty_type_names", default: "1" },
        { name: "priority", path: "/other#priority", default: "0" },
        { name: "pulsar_max_wait_ms", path: "/other#pulsar_max_wait_ms", default: "5000" },
        { name: "push_external_roles_in_interserver_queries", path: "/other#push_external_roles_in_interserver_queries", default: "1" },
        { name: "qbit_one_bit_symmetric_distance", path: "/other#qbit_one_bit_symmetric_distance", default: "0" },
        { name: "query_condition_cache_time_condition_grid_factor", path: "/other#query_condition_cache_time_condition_grid_factor", default: "1" },
        { name: "query_metric_log_interval", path: "/other#query_metric_log_interval", default: "-1" },
        { name: "queue_max_wait_ms", path: "/other#queue_max_wait_ms", default: "0" },
        { name: "rabbitmq_max_wait_ms", path: "/other#rabbitmq_max_wait_ms", default: "5000" },
        { name: "readonly", path: "/other#readonly", default: "0" },
        { name: "reattach_tables_before_query_execution_probability", path: "/other#reattach_tables_before_query_execution_probability", default: "0" },
        { name: "recursive_cte_max_steps_in_type_inference", path: "/other#recursive_cte_max_steps_in_type_inference", default: "10" },
        { name: "regexp_max_matches_per_row", path: "/other#regexp_max_matches_per_row", default: "1000" },
        { name: "reject_expensive_hyperscan_regexps", path: "/other#reject_expensive_hyperscan_regexps", default: "1" },
        { name: "remerge_sort_lowered_memory_bytes_ratio", path: "/other#remerge_sort_lowered_memory_bytes_ratio", default: "2" },
        { name: "remote_read_min_bytes_for_seek", path: "/other#remote_read_min_bytes_for_seek", default: "4194304" },
        { name: "rename_files_after_processing", path: "/other#rename_files_after_processing", default: '""' },
        { name: "replication_wait_for_inactive_replica_timeout", path: "/other#replication_wait_for_inactive_replica_timeout", default: "120" },
        { name: "reserve_memory", path: "/other#reserve_memory", default: "0" },
        { name: "restore_replicated_merge_tree_to_shared_merge_tree", path: "/other#restore_replicated_merge_tree_to_shared_merge_tree", default: "0" },
        { name: "result_overflow_mode", path: "/other#result_overflow_mode", default: "throw" },
        { name: "resumable_backup_from_snapshot", path: "/other#resumable_backup_from_snapshot", default: "0" },
        { name: "rows_before_aggregation", path: "/other#rows_before_aggregation", default: "0" },
        { name: "run_query_in_background", path: "/other#run_query_in_background", default: "0" },
        { name: "secondary_indexes_enable_bulk_filtering", path: "/other#secondary_indexes_enable_bulk_filtering", default: "1" },
        { name: "select", path: "/other#select", default: '""' },
        { name: "select_sequential_consistency", path: "/other#select_sequential_consistency", default: "0" },
        { name: "semi_join_include_columns_from_both_sides", path: "/other#semi_join_include_columns_from_both_sides", default: "1" },
        { name: "session_query_ids_history_size", path: "/other#session_query_ids_history_size", default: "1000" },
        { name: "session_timezone", path: "/other#session_timezone", default: '""' },
        { name: "set_overflow_mode", path: "/other#set_overflow_mode", default: "throw" },
        { name: "single_join_prefer_left_table", path: "/other#single_join_prefer_left_table", default: "1" },
        { name: "skip_redundant_aliases_in_udf", path: "/other#skip_redundant_aliases_in_udf", default: "0" },
        { name: "sleep_after_receiving_query_ms", path: "/other#sleep_after_receiving_query_ms", default: "0" },
        { name: "snappy_mode", path: "/other#snappy_mode", default: "basic" },
        { name: "sort", path: "/other#sort", default: '""' },
        { name: "sort_overflow_mode", path: "/other#sort_overflow_mode", default: "throw" },
        { name: "splitby_max_substrings_includes_remaining_string", path: "/other#splitby_max_substrings_includes_remaining_string", default: "0" },
        { name: "sql_compatible_division_for_integers", path: "/other#sql_compatible_division_for_integers", default: "0" },
        { name: "sql_security_view_isolation", path: "/other#sql_security_view_isolation", default: "opaque" },
        { name: "statistics_max_set_size_for_exact_selectivity_estimation", path: "/other#statistics_max_set_size_for_exact_selectivity_estimation", default: "10000" },
        { name: "stop_refreshable_materialized_views_on_startup", path: "/other#stop_refreshable_materialized_views_on_startup", default: "0" },
        { name: "tcp_keep_alive_timeout", path: "/other#tcp_keep_alive_timeout", default: "290" },
        { name: "temporary_data_in_cache_reserve_space_wait_lock_timeout_milliseconds", path: "/other#temporary_data_in_cache_reserve_space_wait_lock_timeout_milliseconds", default: "600000" },
        { name: "throw_if_no_data_to_insert", path: "/other#throw_if_no_data_to_insert", default: "1" },
        { name: "time_series_prefer_recent_samples_table", path: "/other#time_series_prefer_recent_samples_table", default: "1" },
        { name: "timeout_before_checking_execution_speed", path: "/other#timeout_before_checking_execution_speed", default: "10" },
        { name: "to_start_of_interval_preserves_argument_type", path: "/other#to_start_of_interval_preserves_argument_type", default: "1" },
        { name: "transfer_overflow_mode", path: "/other#transfer_overflow_mode", default: "throw" },
        { name: "transform_null_in", path: "/other#transform_null_in", default: "0" },
        { name: "traverse_shadow_remote_data_paths", path: "/other#traverse_shadow_remote_data_paths", default: "0" },
        { name: "truncate_removes_parts_immediately", path: "/other#truncate_removes_parts_immediately", default: "0" },
        { name: "union_default_mode", path: "/other#union_default_mode", default: '""' },
        { name: "unknown_packet_in_send_data", path: "/other#unknown_packet_in_send_data", default: "0" },
        { name: "variant_throw_on_type_mismatch", path: "/other#variant_throw_on_type_mismatch", default: "1" },
        { name: "wait_changes_become_visible_after_commit_mode", path: "/other#wait_changes_become_visible_after_commit_mode", default: "wait_unknown" },
        { name: "wait_changes_become_visible_timeout_ms", path: "/other#wait_changes_become_visible_timeout_ms", default: "10000" },
        { name: "weight", path: "/other#weight", default: "1" },
        { name: "window_sliding_aggregation_min_frame_rows", path: "/other#window_sliding_aggregation_min_frame_rows", default: "1000" },
        { name: "workload", path: "/other#workload", default: "default" },
        { name: "workload_admission_timeout_ms", path: "/other#workload_admission_timeout_ms", default: "0" },
        { name: "workload_priority", path: "/other#workload_priority", default: "0" },
        { name: "write_full_path_in_iceberg_metadata", path: "/other#write_full_path_in_iceberg_metadata", default: "0" },
        { name: "zstd_window_log_max", path: "/other#zstd_window_log_max", default: "0" }
      ],
      children: []
    }
  ])
  const [settingAliases] = useState(() => ({
    adaptive_aggregator_combine_rows: ["adaptive_aggregator_combine_arg_min_max"],
    allow_ai_functions: ["allow_experimental_ai_functions"],
    allow_correlated_subqueries: ["allow_experimental_correlated_subqueries"],
    allow_database_glue_catalog: ["allow_experimental_database_glue_catalog"],
    allow_database_iceberg: ["allow_experimental_database_iceberg"],
    allow_database_unity_catalog: ["allow_experimental_database_unity_catalog"],
    allow_delta_lake_writes: ["allow_experimental_delta_lake_writes"],
    allow_experimental_analyzer: ["enable_analyzer"],
    allow_experimental_parallel_reading_from_replicas: ["enable_parallel_replicas"],
    allow_expire_snapshots: ["allow_experimental_expire_snapshots"],
    allow_geo_types_in_iceberg: ["allow_experimental_geo_types_in_iceberg"],
    allow_insert_into_iceberg: ["allow_experimental_insert_into_iceberg"],
    allow_join_right_table_sorting: ["allow_experimental_join_right_table_sorting"],
    allow_kafka_offsets_storage_in_keeper: ["allow_experimental_kafka_offsets_storage_in_keeper"],
    allow_statistics: ["allow_experimental_statistics"],
    allow_statistics_optimize: ["allow_statistic_optimize"],
    allow_suspicious_indexes: ["allow_suspicious_indices"],
    allow_url_wildcard_from_index_pages: ["allow_experimental_url_wildcard_from_index_pages"],
    alter_sync: ["replication_alter_partitions_sync"],
    async_insert_busy_timeout_max_ms: ["async_insert_busy_timeout_ms"],
    distributed_background_insert_batch: ["distributed_directory_monitor_batch_inserts"],
    distributed_background_insert_max_sleep_time_ms: ["distributed_directory_monitor_max_sleep_time_ms"],
    distributed_background_insert_sleep_time_ms: ["distributed_directory_monitor_sleep_time_ms"],
    distributed_background_insert_split_batch_on_failure: ["distributed_directory_monitor_split_batch_on_failure"],
    distributed_background_insert_timeout: ["insert_distributed_timeout"],
    distributed_foreground_insert: ["insert_distributed_sync"],
    enable_cleanup_old_data_files_compaction: ["allow_experimental_cleanup_old_data_files_compaction"],
    enable_database_hms_catalog: ["allow_experimental_database_hms_catalog"],
    enable_database_materialized_postgresql: ["allow_experimental_database_materialized_postgresql"],
    enable_database_paimon_rest_catalog: ["allow_experimental_database_paimon_rest_catalog"],
    enable_eval_table_function: ["allow_experimental_eval_table_function"],
    enable_full_text_index: ["allow_experimental_full_text_index"],
    enable_funnel_functions: ["allow_experimental_funnel_functions"],
    enable_json_lazy_type_hints: ["allow_experimental_json_lazy_type_hints"],
    enable_kusto_dialect: ["allow_experimental_kusto_dialect"],
    enable_lateral_join: ["allow_experimental_lateral_join"],
    enable_lightweight_delete: ["allow_experimental_lightweight_delete"],
    enable_lightweight_update: ["allow_experimental_lightweight_update"],
    enable_materialized_postgresql_table: ["allow_experimental_materialized_postgresql_table"],
    enable_nullable_tuple_type: ["allow_experimental_nullable_tuple_type"],
    enable_object_storage_queue_hive_partitioning: ["allow_experimental_object_storage_queue_hive_partitioning"],
    enable_paimon_storage_engine: ["allow_experimental_paimon_storage_engine"],
    enable_polyglot_dialect: ["allow_experimental_polyglot_dialect"],
    enable_prql_dialect: ["allow_experimental_prql_dialect"],
    enable_time_series_aggregate_functions: ["allow_experimental_ts_to_grid_aggregate_function", "allow_experimental_time_series_aggregate_functions"],
    enable_time_series_table: ["allow_experimental_time_series_table"],
    enable_time_time64_type: ["allow_experimental_time_time64_type"],
    enable_unique_key: ["allow_experimental_unique_key"],
    enable_ytsaurus_dictionary_source: ["allow_experimental_ytsaurus_dictionary_source"],
    enable_ytsaurus_table_engine: ["allow_experimental_ytsaurus_table_engine"],
    enable_ytsaurus_table_function: ["allow_experimental_ytsaurus_table_function"],
    extract_key_value_pairs_max_pairs_per_row: ["extract_kvp_max_pairs_per_row"],
    force_data_skipping_indexes: ["force_data_skipping_indices"],
    ignore_data_skipping_indexes: ["ignore_data_skipping_indices"],
    max_insert_block_size: ["max_insert_block_size_rows"],
    merge_tree_min_bytes_per_task_for_remote_reading: ["filesystem_prefetch_min_bytes_for_single_read_task"],
    optimize_use_projections: ["allow_experimental_projection_optimization"],
    os_threads_nice_value_query: ["os_thread_priority"],
    promql_evaluation_time: ["evaluation_time"],
    query_plan_reuse_storage_ordering_for_window_functions: ["optimize_read_in_window_order"],
    s3_allow_server_credentials_in_user_queries: ["allow_server_credentials_in_user_queries"],
    secondary_indexes_enable_bulk_filtering: ["secondary_indices_enable_bulk_filtering"],
    use_partition_pruning: ["use_partition_key"],
    vector_search_index_fetch_multiplier: ["vector_search_postfilter_multiplier"]
  }))
  const [allGroupKeys] = useState(() => {
    const collectGroupKeys = (items, path = []) =>
      items.flatMap((entry) => {
        const key = [...path, entry.label].join("/")
        return [key, ...collectGroupKeys(entry.children, [...path, entry.label])]
      })
    return collectGroupKeys(entries)
  })
  const [expandedGroups, setExpandedGroups] = useState(() => new Set())
  const [searchTerm, setSearchTerm] = useState("")
  const normalizedSearch = searchTerm.trim().toLowerCase()
  const toPlainSearchTerms = (value) =>
    value
      .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
      .toLowerCase()
      .split(/[^a-z0-9]+/)
      .filter((term) => term.length > 1)
      .map((term) => (term.length > 3 && term.endsWith("s") ? term.slice(0, -1) : term))
  const usesWildcard = normalizedSearch.includes("%")
  const plainSearchTerms = toPlainSearchTerms(searchTerm)
  const isSearching = usesWildcard ? normalizedSearch.replaceAll("%", "").trim().length > 0 : plainSearchTerms.length > 0

  const matchesSearch = (value) => {
    const candidate = value.toLowerCase()
    if (!isSearching) return true
    if (!usesWildcard) {
      const candidateTerms = toPlainSearchTerms(value)
      return plainSearchTerms.every((searchTerm) => candidateTerms.some((candidateTerm) => candidateTerm.startsWith(searchTerm)))
    }

    const parts = normalizedSearch.split("%")
    let position = 0
    for (let index = 0; index < parts.length; index += 1) {
      const part = parts[index]
      if (!part) continue
      const matchPosition = candidate.indexOf(part, position)
      if (matchPosition < 0) return false
      if (index === 0 && !normalizedSearch.startsWith("%") && matchPosition !== 0) {
        return false
      }
      position = matchPosition + part.length
    }

    const lastPart = parts[parts.length - 1]
    return normalizedSearch.endsWith("%") || !lastPart || position === candidate.length
  }

  const filterEntry = (entry) => {
    const settings = entry.settings.filter((setting) => matchesSearch([setting.name, ...(settingAliases[setting.name] || [])].join(" ")))
    const children = entry.children.map(filterEntry).filter(Boolean)
    const count = settings.length + children.reduce((total, child) => total + child.count, 0)
    if (!count) return null
    return { ...entry, count, settings, children }
  }

  const filteredEntries = isSearching ? entries.map(filterEntry).filter(Boolean) : entries
  const matchingCount = filteredEntries.reduce((total, entry) => total + entry.count, 0)
  const allGroupsExpanded = allGroupKeys.length > 0 && allGroupKeys.every((key) => expandedGroups.has(key))

  const toggleGroup = (key) => {
    setExpandedGroups((current) => {
      const next = new Set(current)
      if (next.has(key)) next.delete(key)
      else next.add(key)
      return next
    })
  }

  const toggleAllGroups = () => {
    setExpandedGroups((current) => {
      const shouldCollapse = allGroupKeys.every((key) => current.has(key))
      return shouldCollapse ? new Set() : new Set(allGroupKeys)
    })
  }

  const branchPrefix = (continuations, isLast) => {
    const prefix = continuations.map((continued) => (continued ? "│  " : "   ")).join("")
    return `${prefix}${isLast ? "└─ " : "├─ "}`
  }

  const branch = (value) => (
    <span aria-hidden="true" className="shrink-0 select-none text-gray-400 dark:text-gray-600" style={{ whiteSpace: "pre" }}>
      {value}
    </span>
  )

  const renderGroup = (entry, continuations = [], isLast = false, path = []) => {
    const key = [...path, entry.label].join("/")
    const isOpen = isSearching || expandedGroups.has(key)
    const items = [...entry.settings.map((setting) => ({ type: "setting", value: setting })), ...entry.children.map((child) => ({ type: "group", value: child }))]
    const countLabel = `${entry.count} ${entry.count === 1 ? "paramètre" : "paramètres"}`

    return (
      <div key={key} className="min-w-max">
        <button
          type="button"
          aria-expanded={isOpen}
          disabled={isSearching}
          onClick={() => toggleGroup(key)}
          className="flex min-w-max items-baseline whitespace-nowrap text-left"
          style={{
            appearance: "none",
            background: "transparent",
            border: 0,
            color: "inherit",
            cursor: isSearching ? "default" : "pointer",
            font: "inherit",
            lineHeight: "inherit",
            padding: 0
          }}
        >
          <span aria-hidden="true" style={{ display: "inline-block", width: "1rem" }}>
            {isOpen ? "▾" : "▸"}
          </span>
          {branch(branchPrefix(continuations, isLast))}
          <span className="font-medium">{entry.label}</span>
          <span className="ml-3 text-xs text-gray-500 dark:text-gray-400">{countLabel}</span>
        </button>
        {isOpen &&
          items.map((item, index) => {
            const itemIsLast = index === items.length - 1
            const childContinuations = [...continuations, !isLast]
            if (item.type === "group") {
              return renderGroup(item.value, childContinuations, itemIsLast, [...path, entry.label])
            }
            return (
              <div key={item.value.name} className="grid min-w-max items-start gap-x-3 whitespace-nowrap" style={{ gridTemplateColumns: "44ch max-content" }}>
                <span className="flex min-w-0 items-start">
                  <span aria-hidden="true" className="w-4 shrink-0" />
                  {branch(branchPrefix(childContinuations, itemIsLast))}
                  <a href={`https://clickhouse.com/docs${baseRoute}${item.value.path}`} className="min-w-0 whitespace-normal no-underline hover:underline" style={{ overflowWrap: "anywhere" }}>
                    {item.value.name.split("_").map((part, index, parts) => (
                      <span key={`${part}-${index}`}>
                        {part}
                        {index < parts.length - 1 ? "_" : ""}
                        {index < parts.length - 1 && <wbr />}
                      </span>
                    ))}
                  </a>
                </span>
                {item.value.default !== undefined && (
                  <span title="Valeur par défaut" className="whitespace-nowrap text-gray-500 dark:text-gray-400">
                    (par défaut : {item.value.default})
                  </span>
                )}
              </div>
            )
          })}
      </div>
    )
  }

  return (
    <div className="not-prose my-6 w-full">
      <div className="relative w-full">
        <svg
          aria-hidden="true"
          viewBox="0 0 24 24"
          fill="none"
          stroke="currentColor"
          strokeWidth="2"
          strokeLinecap="round"
          strokeLinejoin="round"
          className="pointer-events-none absolute left-3 h-4 w-4 text-gray-500 dark:text-gray-400"
          style={{ top: "50%", transform: "translateY(-50%)" }}
        >
          <circle cx="11" cy="11" r="8" />
          <path d="m21 21-4.3-4.3" />
        </svg>
        <input
          aria-label="Rechercher des paramètres"
          type="search"
          value={searchTerm}
          onChange={(event) => setSearchTerm(event.target.value)}
          placeholder="Rechercher des paramètres, par ex. parallel replicas ou %materialized%"
          className="w-full rounded-lg border border-gray-500 bg-gray-50 py-2 pl-9 pr-3 text-sm text-gray-900 placeholder:text-gray-600 focus:border-gray-600 focus:outline-0 focus-visible:outline-0 dark:border-white/30 dark:bg-white/5 dark:text-white dark:placeholder:text-gray-400 dark:focus:border-[#fdff75]"
        />
      </div>
      {isSearching && (
        <div className="mt-2 text-right text-xs text-gray-500 dark:text-gray-400">
          <span>
            {matchingCount} {matchingCount === 1 ? "paramètre correspondant" : "paramètres correspondants"}
          </span>
        </div>
      )}
      <div className="mt-3 w-full overflow-x-auto rounded-xl border border-gray-200 bg-gray-50/50 px-4 py-3 font-mono text-sm leading-6 dark:border-white/10 dark:bg-transparent">
        <div className="flex min-w-full items-center justify-between gap-4">
          <div className="min-w-max font-semibold">/session-settings</div>
          <button
            type="button"
            aria-label={allGroupsExpanded ? "Tout réduire" : "Tout développer"}
            aria-pressed={allGroupsExpanded}
            disabled={isSearching}
            onClick={toggleAllGroups}
            className="inline-flex shrink-0 items-center gap-1 whitespace-nowrap rounded border-0 bg-transparent px-1 py-0.5 font-sans text-xs font-medium text-gray-600 hover:text-gray-900 focus:outline-0 focus-visible:text-gray-900 disabled:cursor-not-allowed disabled:opacity-50 dark:text-gray-400 dark:hover:text-[#fdff75] dark:focus-visible:text-[#fdff75]"
          >
            <svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" className="h-3 w-3">
              {allGroupsExpanded ? <path d="m6 9 6 6 6-6" /> : <path d="m9 18 6-6-6-6" />}
            </svg>
            <span>{allGroupsExpanded ? "Tout réduire" : "Tout développer"}</span>
          </button>
        </div>
        {filteredEntries.length > 0 ? (
          filteredEntries.map((entry, index) => renderGroup(entry, [], index === filteredEntries.length - 1))
        ) : (
          <div className="py-2 text-gray-500 dark:text-gray-400">Aucun paramètre correspondant</div>
        )}
      </div>
    </div>
  )
}

export default SessionSettingsExplorer;