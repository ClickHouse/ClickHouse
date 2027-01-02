const ServerSettingsExplorer = ({ href: baseRoute }) => {
  // Mintlify's production renderer evaluates the exported component without
  // preserving module-scope bindings. Lazy state keeps the generated data in
  // that evaluation scope while constructing it only once per mount.
  const [entries] = useState(() => [
    {
      label: "access_control_*",
      count: 2,
      settings: [
        { name: "access_control_improvements", path: "/access-control#access_control_improvements" },
        { name: "access_control_path", path: "/access-control#access_control_path" }
      ],
      children: []
    },
    {
      label: "aggregate_function_*",
      count: 2,
      settings: [
        { name: "aggregate_function_group_array_action_when_limit_is_reached", path: "/aggregate-function#aggregate_function_group_array_action_when_limit_is_reached", default: "throw" },
        { name: "aggregate_function_group_array_max_element_size", path: "/aggregate-function#aggregate_function_group_array_max_element_size", default: "16777215" }
      ],
      children: []
    },
    {
      label: "ai_call_*",
      count: 2,
      settings: [
        { name: "ai_call_result_cache_size", path: "/ai-call#ai_call_result_cache_size", default: "67108864" },
        { name: "ai_call_result_cache_ttl", path: "/ai-call#ai_call_result_cache_ttl", default: "0" }
      ],
      children: []
    },
    {
      label: "ai_function_*",
      count: 3,
      settings: [
        { name: "ai_function_max_thread_pool_free_size", path: "/ai-function#ai_function_max_thread_pool_free_size", default: "0" },
        { name: "ai_function_max_thread_pool_size", path: "/ai-function#ai_function_max_thread_pool_size", default: "1000" },
        { name: "ai_function_thread_pool_queue_size", path: "/ai-function#ai_function_thread_pool_queue_size", default: "10000" }
      ],
      children: []
    },
    {
      label: "allow_*",
      count: 6,
      settings: [
        { name: "allow_feature_tier", path: "/allow#allow_feature_tier", default: "0" },
        { name: "allow_impersonate_user", path: "/allow#allow_impersonate_user", default: "0" },
        { name: "allow_implicit_no_password", path: "/allow#allow_implicit_no_password", default: "true" },
        { name: "allow_no_password", path: "/allow#allow_no_password", default: "true" },
        { name: "allow_plaintext_password", path: "/allow#allow_plaintext_password", default: "true" },
        { name: "allow_use_jemalloc_memory", path: "/allow#allow_use_jemalloc_memory", default: "1" }
      ],
      children: []
    },
    {
      label: "allow_experimental_*",
      count: 4,
      settings: [
        { name: "allow_experimental_cluster_discovery", path: "/allow-experimental#allow_experimental_cluster_discovery", default: '""' },
        { name: "allow_experimental_executable_udf_drivers", path: "/allow-experimental#allow_experimental_executable_udf_drivers", default: "0" },
        { name: "allow_experimental_webassembly_udf", path: "/allow-experimental#allow_experimental_webassembly_udf", default: "0" },
        { name: "allow_experimental_webterminal", path: "/allow-experimental#allow_experimental_webterminal", default: "1" }
      ],
      children: []
    },
    {
      label: "amber_connections_*",
      count: 6,
      settings: [
        { name: "amber_connections_hard_limit", path: "/amber-connections#amber_connections_hard_limit", default: "200000" },
        { name: "amber_connections_rcvbuf", path: "/amber-connections#amber_connections_rcvbuf", default: "204800" },
        { name: "amber_connections_sndbuf", path: "/amber-connections#amber_connections_sndbuf", default: "0" },
        { name: "amber_connections_soft_limit", path: "/amber-connections#amber_connections_soft_limit", default: "5000" },
        { name: "amber_connections_store_limit", path: "/amber-connections#amber_connections_store_limit", default: "10000" },
        { name: "amber_connections_warn_limit", path: "/amber-connections#amber_connections_warn_limit", default: "8000" }
      ],
      children: []
    },
    {
      label: "async_insert_*",
      count: 2,
      settings: [
        { name: "async_insert_queue_flush_on_shutdown", path: "/async-insert#async_insert_queue_flush_on_shutdown", default: "1" },
        { name: "async_insert_threads", path: "/async-insert#async_insert_threads", default: "16" }
      ],
      children: []
    },
    {
      label: "async_load_*",
      count: 2,
      settings: [
        { name: "async_load_databases", path: "/async-load#async_load_databases", default: "1" },
        { name: "async_load_system_database", path: "/async-load#async_load_system_database", default: "0" }
      ],
      children: []
    },
    {
      label: "asynchronous_*",
      count: 3,
      settings: [
        { name: "asynchronous_heavy_metrics_update_period_s", path: "/asynchronous#asynchronous_heavy_metrics_update_period_s", default: "120" },
        { name: "asynchronous_insert_log", path: "/asynchronous#asynchronous_insert_log" },
        { name: "asynchronous_metric_log", path: "/asynchronous#asynchronous_metric_log" }
      ],
      children: []
    },
    {
      label: "asynchronous_metrics_*",
      count: 4,
      settings: [
        { name: "asynchronous_metrics_enable_heavy_metrics", path: "/asynchronous-metrics#asynchronous_metrics_enable_heavy_metrics", default: "0" },
        { name: "asynchronous_metrics_keeper_metrics_only", path: "/asynchronous-metrics#asynchronous_metrics_keeper_metrics_only", default: "0" },
        { name: "asynchronous_metrics_key_values_mode", path: "/asynchronous-metrics#asynchronous_metrics_key_values_mode", default: "key_values" },
        { name: "asynchronous_metrics_update_period_s", path: "/asynchronous-metrics#asynchronous_metrics_update_period_s", default: "1" }
      ],
      children: []
    },
    {
      label: "background_*",
      count: 8,
      settings: [
        { name: "background_buffer_flush_schedule_pool_size", path: "/background#background_buffer_flush_schedule_pool_size", default: "16" },
        { name: "background_common_pool_size", path: "/background#background_common_pool_size", default: "8" },
        { name: "background_distributed_schedule_pool_size", path: "/background#background_distributed_schedule_pool_size", default: "16" },
        { name: "background_fetches_pool_size", path: "/background#background_fetches_pool_size", default: "16" },
        { name: "background_message_broker_schedule_pool_size", path: "/background#background_message_broker_schedule_pool_size", default: "16" },
        { name: "background_move_pool_size", path: "/background#background_move_pool_size", default: "8" },
        { name: "background_pool_size", path: "/background#background_pool_size", default: "16" },
        { name: "background_streaming_schedule_pool_size", path: "/background#background_streaming_schedule_pool_size", default: "16" }
      ],
      children: []
    },
    {
      label: "background_merges_*",
      count: 2,
      settings: [
        { name: "background_merges_mutations_concurrency_ratio", path: "/background-merges#background_merges_mutations_concurrency_ratio", default: "2" },
        { name: "background_merges_mutations_scheduling_policy", path: "/background-merges#background_merges_mutations_scheduling_policy", default: "round_robin" }
      ],
      children: []
    },
    {
      label: "background_schedule_*",
      count: 4,
      settings: [
        { name: "background_schedule_pool_initial_size", path: "/background-schedule#background_schedule_pool_initial_size", default: "16" },
        { name: "background_schedule_pool_log", path: "/background-schedule#background_schedule_pool_log" },
        { name: "background_schedule_pool_max_parallel_tasks_per_type_ratio", path: "/background-schedule#background_schedule_pool_max_parallel_tasks_per_type_ratio", default: "0.8" },
        { name: "background_schedule_pool_size", path: "/background-schedule#background_schedule_pool_size", default: "512" }
      ],
      children: []
    },
    {
      label: "backup_*",
      count: 2,
      settings: [
        { name: "backup_log", path: "/backup#backup_log" },
        { name: "backup_threads", path: "/backup#backup_threads", default: "16" }
      ],
      children: []
    },
    {
      label: "backups_*",
      count: 2,
      settings: [
        { name: "backups", path: "/backups#backups" },
        { name: "backups_io_thread_pool_queue_size", path: "/backups#backups_io_thread_pool_queue_size", default: "0" }
      ],
      children: []
    },
    {
      label: "columns_cache_*",
      count: 6,
      settings: [
        { name: "columns_cache_free_memory_ratio", path: "/columns-cache#columns_cache_free_memory_ratio", default: "0.15" },
        { name: "columns_cache_history_window_ms", path: "/columns-cache#columns_cache_history_window_ms", default: "1000" },
        { name: "columns_cache_policy", path: "/columns-cache#columns_cache_policy", default: "SLRU" },
        { name: "columns_cache_size", path: "/columns-cache#columns_cache_size", default: "2147483648" },
        { name: "columns_cache_size_ratio", path: "/columns-cache#columns_cache_size_ratio", default: "0.5" },
        { name: "columns_cache_size_to_ram_ratio", path: "/columns-cache#columns_cache_size_to_ram_ratio", default: "0.1" }
      ],
      children: []
    },
    {
      label: "compiled_expression_*",
      count: 2,
      settings: [
        { name: "compiled_expression_cache_elements_size", path: "/compiled-expression#compiled_expression_cache_elements_size", default: "10000" },
        { name: "compiled_expression_cache_size", path: "/compiled-expression#compiled_expression_cache_size", default: "134217728" }
      ],
      children: []
    },
    {
      label: "concurrent_threads_*",
      count: 4,
      settings: [
        { name: "concurrent_threads_lazy_allocation", path: "/concurrent-threads#concurrent_threads_lazy_allocation", default: "1" },
        { name: "concurrent_threads_scheduler", path: "/concurrent-threads#concurrent_threads_scheduler", default: "max_min_fair" },
        { name: "concurrent_threads_soft_limit_num", path: "/concurrent-threads#concurrent_threads_soft_limit_num", default: "0" },
        { name: "concurrent_threads_soft_limit_ratio_to_cores", path: "/concurrent-threads#concurrent_threads_soft_limit_ratio_to_cores", default: "2" }
      ],
      children: []
    },
    {
      label: "cpu_slot_*",
      count: 4,
      settings: [
        { name: "cpu_slot_parking", path: "/cpu-slot#cpu_slot_parking", default: "1" },
        { name: "cpu_slot_preemption", path: "/cpu-slot#cpu_slot_preemption", default: "1" },
        { name: "cpu_slot_preemption_timeout_ms", path: "/cpu-slot#cpu_slot_preemption_timeout_ms", default: "1000" },
        { name: "cpu_slot_quantum_ns", path: "/cpu-slot#cpu_slot_quantum_ns", default: "10000000" }
      ],
      children: []
    },
    {
      label: "custom_*",
      count: 2,
      settings: [
        { name: "custom_cached_disks_base_directory", path: "/custom#custom_cached_disks_base_directory" },
        { name: "custom_settings_prefixes", path: "/custom#custom_settings_prefixes" }
      ],
      children: []
    },
    {
      label: "database_catalog_*",
      count: 6,
      settings: [
        { name: "database_catalog_drop_error_cooldown_sec", path: "/database-catalog#database_catalog_drop_error_cooldown_sec", default: "5" },
        { name: "database_catalog_drop_table_concurrency", path: "/database-catalog#database_catalog_drop_table_concurrency", default: "16" },
        { name: "database_catalog_shutdown_table_concurrency", path: "/database-catalog#database_catalog_shutdown_table_concurrency", default: "0" },
        { name: "database_catalog_unused_dir_cleanup_period_sec", path: "/database-catalog#database_catalog_unused_dir_cleanup_period_sec", default: "86400" },
        { name: "database_catalog_unused_dir_hide_timeout_sec", path: "/database-catalog#database_catalog_unused_dir_hide_timeout_sec", default: "3600" },
        { name: "database_catalog_unused_dir_rm_timeout_sec", path: "/database-catalog#database_catalog_unused_dir_rm_timeout_sec", default: "2592000" }
      ],
      children: []
    },
    {
      label: "database_replicated_*",
      count: 2,
      settings: [
        { name: "database_replicated_allow_detach_permanently", path: "/database-replicated#database_replicated_allow_detach_permanently", default: "1" },
        { name: "database_replicated_drop_broken_tables", path: "/database-replicated#database_replicated_drop_broken_tables", default: "0" }
      ],
      children: []
    },
    {
      label: "default_*",
      count: 5,
      settings: [
        { name: "default_database", path: "/default#default_database", default: "default" },
        { name: "default_password_type", path: "/default#default_password_type", default: "sha256_password" },
        { name: "default_profile", path: "/default#default_profile", default: "default" },
        { name: "default_session_timeout", path: "/default#default_session_timeout", default: "60" },
        { name: "default_session_user", path: "/default#default_session_user", default: "default" }
      ],
      children: []
    },
    {
      label: "default_replica_*",
      count: 2,
      settings: [
        { name: "default_replica_name", path: "/default-replica#default_replica_name", default: "{replica}" },
        { name: "default_replica_path", path: "/default-replica#default_replica_path", default: "/clickhouse/tables/{uuid}/{shard}" }
      ],
      children: []
    },
    {
      label: "dictionaries_*",
      count: 4,
      settings: [
        { name: "dictionaries_config", path: "/dictionaries#dictionaries_config" },
        { name: "dictionaries_external_source_queries_select_only", path: "/dictionaries#dictionaries_external_source_queries_select_only", default: "1" },
        { name: "dictionaries_lazy_load", path: "/dictionaries#dictionaries_lazy_load", default: "1" },
        { name: "dictionaries_lib_path", path: "/dictionaries#dictionaries_lib_path", default: "/var/lib/clickhouse/dictionaries_lib/" }
      ],
      children: []
    },
    {
      label: "disable_*",
      count: 3,
      settings: [
        { name: "disable_insertion_and_mutation", path: "/disable#disable_insertion_and_mutation", default: "0" },
        { name: "disable_internal_dns_cache", path: "/disable#disable_internal_dns_cache", default: "0" },
        { name: "disable_tunneling_for_https_requests_over_http_proxy", path: "/disable#disable_tunneling_for_https_requests_over_http_proxy", default: "false" }
      ],
      children: []
    },
    {
      label: "disk_connections_*",
      count: 6,
      settings: [
        { name: "disk_connections_hard_limit", path: "/disk-connections#disk_connections_hard_limit", default: "200000" },
        { name: "disk_connections_rcvbuf", path: "/disk-connections#disk_connections_rcvbuf", default: "204800" },
        { name: "disk_connections_sndbuf", path: "/disk-connections#disk_connections_sndbuf", default: "0" },
        { name: "disk_connections_soft_limit", path: "/disk-connections#disk_connections_soft_limit", default: "5000" },
        { name: "disk_connections_store_limit", path: "/disk-connections#disk_connections_store_limit", default: "10000" },
        { name: "disk_connections_warn_limit", path: "/disk-connections#disk_connections_warn_limit", default: "8000" }
      ],
      children: []
    },
    {
      label: "distributed_*",
      count: 9,
      settings: [
        { name: "distributed_ddl.cleanup_delay_period", path: "/distributed#distributed_ddl.cleanup_delay_period", default: "60" },
        { name: "distributed_ddl.max_tasks_in_queue", path: "/distributed#distributed_ddl.max_tasks_in_queue", default: "1000" },
        { name: "distributed_ddl.path", path: "/distributed#distributed_ddl.path", default: "/clickhouse/task_queue/ddl/" },
        { name: "distributed_ddl.pool_size", path: "/distributed#distributed_ddl.pool_size", default: "1" },
        { name: "distributed_ddl.profile", path: "/distributed#distributed_ddl.profile", default: '""' },
        { name: "distributed_ddl.replicas_path", path: "/distributed#distributed_ddl.replicas_path", default: "/clickhouse/task_queue/replicas/" },
        { name: "distributed_ddl.task_max_lifetime", path: "/distributed#distributed_ddl.task_max_lifetime", default: "604800" },
        { name: "distributed_query_temporary_files_remover_max_pending_files", path: "/distributed#distributed_query_temporary_files_remover_max_pending_files", default: "100000" },
        { name: "distributed_query_temporary_files_remover_threads", path: "/distributed#distributed_query_temporary_files_remover_threads", default: "2" }
      ],
      children: []
    },
    {
      label: "distributed_cache_*",
      count: 24,
      settings: [
        { name: "distributed_cache_apply_throttling_settings_from_client", path: "/distributed-cache#distributed_cache_apply_throttling_settings_from_client", default: "1" },
        { name: "distributed_cache_keep_up_free_connections_ratio", path: "/distributed-cache#distributed_cache_keep_up_free_connections_ratio", default: "0.1" },
        { name: "distributed_cache_max_request_processing_time_ms", path: "/distributed-cache#distributed_cache_max_request_processing_time_ms", default: "60000" },
        { name: "distributed_cache_slow_down_min_stuck_requests", path: "/distributed-cache#distributed_cache_slow_down_min_stuck_requests", default: "10" },
        { name: "distributed_cache_slow_down_stuck_requests_ratio", path: "/distributed-cache#distributed_cache_slow_down_stuck_requests_ratio", default: "0.2" },
        { name: "distributed_cache_slow_down_window_ms", path: "/distributed-cache#distributed_cache_slow_down_window_ms", default: "10000" },
        { name: "distributed_cache_stuck_request_no_progress_timeout_ms", path: "/distributed-cache#distributed_cache_stuck_request_no_progress_timeout_ms", default: "10000" },
        { name: "distributed_cache_stuck_request_scan_interval_ms", path: "/distributed-cache#distributed_cache_stuck_request_scan_interval_ms", default: "5000" },
        {
          name: "distributed_cache_temporary_data_background_retry_delay_milliseconds",
          path: "/distributed-cache#distributed_cache_temporary_data_background_retry_delay_milliseconds",
          default: "30000"
        },
        { name: "distributed_cache_temporary_data_cleanup_period_milliseconds", path: "/distributed-cache#distributed_cache_temporary_data_cleanup_period_milliseconds", default: "1000" },
        {
          name: "distributed_cache_temporary_data_confirmation_retry_delay_milliseconds",
          path: "/distributed-cache#distributed_cache_temporary_data_confirmation_retry_delay_milliseconds",
          default: "500"
        },
        {
          name: "distributed_cache_temporary_data_control_hello_timeout_milliseconds",
          path: "/distributed-cache#distributed_cache_temporary_data_control_hello_timeout_milliseconds",
          default: "2000"
        },
        { name: "distributed_cache_temporary_data_max_bytes_per_server", path: "/distributed-cache#distributed_cache_temporary_data_max_bytes_per_server", default: "1099511627776" },
        { name: "distributed_cache_temporary_data_max_connections_bypassing_pool", path: "/distributed-cache#distributed_cache_temporary_data_max_connections_bypassing_pool", default: "5000" },
        { name: "distributed_cache_temporary_data_max_control_batch_ids", path: "/distributed-cache#distributed_cache_temporary_data_max_control_batch_ids", default: "1024" },
        { name: "distributed_cache_temporary_data_max_files_per_server", path: "/distributed-cache#distributed_cache_temporary_data_max_files_per_server", default: "100000" },
        { name: "distributed_cache_temporary_data_pool_behaviour_on_limit", path: "/distributed-cache#distributed_cache_temporary_data_pool_behaviour_on_limit", default: "allocate_bypassing_pool" },
        { name: "distributed_cache_temporary_data_renewal_period_seconds", path: "/distributed-cache#distributed_cache_temporary_data_renewal_period_seconds", default: "900" },
        { name: "distributed_cache_temporary_data_ttl_seconds", path: "/distributed-cache#distributed_cache_temporary_data_ttl_seconds", default: "3600" },
        { name: "distributed_cache_warmer_max_bytes_in_queue", path: "/distributed-cache#distributed_cache_warmer_max_bytes_in_queue", default: "107374182400" },
        { name: "distributed_cache_warmer_max_file_segment_size", path: "/distributed-cache#distributed_cache_warmer_max_file_segment_size", default: "33554432" },
        { name: "distributed_cache_warmer_max_segments_in_queue", path: "/distributed-cache#distributed_cache_warmer_max_segments_in_queue", default: "100000" },
        {
          name: "distributed_cache_warmer_skip_parts_produced_in_current_availability_zone",
          path: "/distributed-cache#distributed_cache_warmer_skip_parts_produced_in_current_availability_zone",
          default: "1"
        },
        { name: "distributed_cache_write_pool_size", path: "/distributed-cache#distributed_cache_write_pool_size", default: "100" }
      ],
      children: []
    },
    {
      label: "distributed_ddl_*",
      count: 2,
      settings: [
        { name: "distributed_ddl", path: "/distributed-ddl#distributed_ddl" },
        { name: "distributed_ddl_use_initial_user_and_roles", path: "/distributed-ddl#distributed_ddl_use_initial_user_and_roles", default: "0" }
      ],
      children: []
    },
    {
      label: "dns_allow_*",
      count: 2,
      settings: [
        { name: "dns_allow_resolve_names_to_ipv4", path: "/dns-allow#dns_allow_resolve_names_to_ipv4", default: "1" },
        { name: "dns_allow_resolve_names_to_ipv6", path: "/dns-allow#dns_allow_resolve_names_to_ipv6", default: "1" }
      ],
      children: []
    },
    {
      label: "dns_cache_*",
      count: 2,
      settings: [
        { name: "dns_cache_max_entries", path: "/dns-cache#dns_cache_max_entries", default: "10000" },
        { name: "dns_cache_update_period", path: "/dns-cache#dns_cache_update_period", default: "15" }
      ],
      children: []
    },
    {
      label: "drop_distributed_*",
      count: 2,
      settings: [
        { name: "drop_distributed_cache_pool_size", path: "/drop-distributed#drop_distributed_cache_pool_size", default: "8" },
        { name: "drop_distributed_cache_queue_size", path: "/drop-distributed#drop_distributed_cache_queue_size", default: "1000" }
      ],
      children: []
    },
    {
      label: "enable_*",
      count: 7,
      settings: [
        { name: "enable_azure_sdk_logging", path: "/enable#enable_azure_sdk_logging", default: "0" },
        { name: "enable_gpu", path: "/enable#enable_gpu", default: "0" },
        { name: "enable_iceberg_rest_catalog", path: "/enable#enable_iceberg_rest_catalog", default: "0" },
        { name: "enable_read_through_distributed_cache", path: "/enable#enable_read_through_distributed_cache", default: "0" },
        { name: "enable_silk_runtime", path: "/enable#enable_silk_runtime", default: "0" },
        { name: "enable_webterminal", path: "/enable#enable_webterminal", default: "1" },
        { name: "enable_write_through_distributed_cache", path: "/enable#enable_write_through_distributed_cache", default: "0" }
      ],
      children: []
    },
    {
      label: "encryption_header_*",
      count: 3,
      settings: [
        { name: "encryption_header_cache_policy", path: "/encryption-header#encryption_header_cache_policy", default: "SLRU" },
        { name: "encryption_header_cache_size", path: "/encryption-header#encryption_header_cache_size", default: "52428800" },
        { name: "encryption_header_cache_size_ratio", path: "/encryption-header#encryption_header_cache_size_ratio", default: "0.5" }
      ],
      children: []
    },
    {
      label: "format_*",
      count: 3,
      settings: [
        { name: "format_parsing_thread_pool_queue_size", path: "/format#format_parsing_thread_pool_queue_size", default: "10000" },
        { name: "format_schema_cache_max_entries", path: "/format#format_schema_cache_max_entries", default: "1000" },
        { name: "format_schema_path", path: "/format#format_schema_path", default: "/var/lib/clickhouse/format_schemas/" }
      ],
      children: []
    },
    {
      label: "global_profiler_*",
      count: 2,
      settings: [
        { name: "global_profiler_cpu_time_period_ns", path: "/global-profiler#global_profiler_cpu_time_period_ns", default: "10000000000" },
        { name: "global_profiler_real_time_period_ns", path: "/global-profiler#global_profiler_real_time_period_ns", default: "10000000000" }
      ],
      children: []
    },
    {
      label: "gpu_*",
      count: 4,
      settings: [
        { name: "gpu_expression_kernel_cache_elements_size", path: "/gpu#gpu_expression_kernel_cache_elements_size", default: "10000" },
        { name: "gpu_expression_kernel_cache_size", path: "/gpu#gpu_expression_kernel_cache_size", default: "268435456" },
        { name: "gpu_memory_pool_release_threshold", path: "/gpu#gpu_memory_pool_release_threshold", default: "18446744073709551615" },
        { name: "gpu_pinned_memory_pool_release_threshold", path: "/gpu#gpu_pinned_memory_pool_release_threshold", default: "1073741824" }
      ],
      children: []
    },
    {
      label: "graphite_*",
      count: 2,
      settings: [
        { name: "graphite", path: "/graphite#graphite" },
        { name: "graphite_rollup", path: "/graphite#graphite_rollup" }
      ],
      children: []
    },
    {
      label: "http_*",
      count: 4,
      settings: [
        { name: "http_allow_path_requests", path: "/http#http_allow_path_requests", default: "1" },
        { name: "http_handlers", path: "/http#http_handlers" },
        { name: "http_options_response", path: "/http#http_options_response" },
        { name: "http_server_default_response", path: "/http#http_server_default_response", default: '"Ok.\\n"' }
      ],
      children: []
    },
    {
      label: "http_connections_*",
      count: 6,
      settings: [
        { name: "http_connections_hard_limit", path: "/http-connections#http_connections_hard_limit", default: "200000" },
        { name: "http_connections_rcvbuf", path: "/http-connections#http_connections_rcvbuf", default: "0" },
        { name: "http_connections_sndbuf", path: "/http-connections#http_connections_sndbuf", default: "0" },
        { name: "http_connections_soft_limit", path: "/http-connections#http_connections_soft_limit", default: "100" },
        { name: "http_connections_store_limit", path: "/http-connections#http_connections_store_limit", default: "1000" },
        { name: "http_connections_warn_limit", path: "/http-connections#http_connections_warn_limit", default: "500" }
      ],
      children: []
    },
    {
      label: "iceberg_catalog_*",
      count: 2,
      settings: [
        { name: "iceberg_catalog_threadpool_pool_size", path: "/iceberg-catalog#iceberg_catalog_threadpool_pool_size", default: "50" },
        { name: "iceberg_catalog_threadpool_queue_size", path: "/iceberg-catalog#iceberg_catalog_threadpool_queue_size", default: "10000" }
      ],
      children: []
    },
    {
      label: "iceberg_compaction_*",
      count: 2,
      settings: [
        { name: "iceberg_compaction_threadpool_pool_size", path: "/iceberg-compaction#iceberg_compaction_threadpool_pool_size", default: "50" },
        { name: "iceberg_compaction_threadpool_queue_size", path: "/iceberg-compaction#iceberg_compaction_threadpool_queue_size", default: "1000000" }
      ],
      children: []
    },
    {
      label: "iceberg_metadata_*",
      count: 4,
      settings: [
        { name: "iceberg_metadata_files_cache_max_entries", path: "/iceberg-metadata#iceberg_metadata_files_cache_max_entries", default: "1000" },
        { name: "iceberg_metadata_files_cache_policy", path: "/iceberg-metadata#iceberg_metadata_files_cache_policy", default: "SLRU" },
        { name: "iceberg_metadata_files_cache_size", path: "/iceberg-metadata#iceberg_metadata_files_cache_size", default: "134217728" },
        { name: "iceberg_metadata_files_cache_size_ratio", path: "/iceberg-metadata#iceberg_metadata_files_cache_size_ratio", default: "0.5" }
      ],
      children: []
    },
    {
      label: "iceberg_scheduler_*",
      count: 2,
      settings: [
        { name: "iceberg_scheduler_compaction_threadpool_pool_size", path: "/iceberg-scheduler#iceberg_scheduler_compaction_threadpool_pool_size", default: "50" },
        { name: "iceberg_scheduler_compaction_threadpool_queue_size", path: "/iceberg-scheduler#iceberg_scheduler_compaction_threadpool_queue_size", default: "1000000" }
      ],
      children: []
    },
    {
      label: "index_mark_*",
      count: 4,
      settings: [
        { name: "index_mark_cache_policy", path: "/index-mark#index_mark_cache_policy", default: "SLRU" },
        { name: "index_mark_cache_prewarm_ratio", path: "/index-mark#index_mark_cache_prewarm_ratio", default: "0.95" },
        { name: "index_mark_cache_size", path: "/index-mark#index_mark_cache_size", default: "5368709120" },
        { name: "index_mark_cache_size_ratio", path: "/index-mark#index_mark_cache_size_ratio", default: "0.3" }
      ],
      children: []
    },
    {
      label: "index_uncompressed_*",
      count: 3,
      settings: [
        { name: "index_uncompressed_cache_policy", path: "/index-uncompressed#index_uncompressed_cache_policy", default: "SLRU" },
        { name: "index_uncompressed_cache_size", path: "/index-uncompressed#index_uncompressed_cache_size", default: "0" },
        { name: "index_uncompressed_cache_size_ratio", path: "/index-uncompressed#index_uncompressed_cache_size_ratio", default: "0.5" }
      ],
      children: []
    },
    {
      label: "interserver_*",
      count: 2,
      settings: [
        { name: "interserver_listen_host", path: "/interserver#interserver_listen_host", default: "listen_host" },
        { name: "interserver_tables_status_require_auth", path: "/interserver#interserver_tables_status_require_auth", default: "1" }
      ],
      children: []
    },
    {
      label: "interserver_http_*",
      count: 3,
      settings: [
        { name: "interserver_http_credentials", path: "/interserver-http#interserver_http_credentials" },
        { name: "interserver_http_host", path: "/interserver-http#interserver_http_host", default: '""' },
        { name: "interserver_http_port", path: "/interserver-http#interserver_http_port", default: "0" }
      ],
      children: []
    },
    {
      label: "interserver_https_*",
      count: 2,
      settings: [
        { name: "interserver_https_host", path: "/interserver-https#interserver_https_host", default: '""' },
        { name: "interserver_https_port", path: "/interserver-https#interserver_https_port", default: "0" }
      ],
      children: []
    },
    {
      label: "jemalloc_*",
      count: 4,
      settings: [
        { name: "jemalloc_collect_global_profile_samples_in_trace_log", path: "/jemalloc#jemalloc_collect_global_profile_samples_in_trace_log", default: "0" },
        { name: "jemalloc_max_background_threads_num", path: "/jemalloc#jemalloc_max_background_threads_num", default: "0" },
        { name: "jemalloc_merge_tree_arenas", path: "/jemalloc#jemalloc_merge_tree_arenas", default: "1" },
        { name: "jemalloc_profiler_sampling_rate", path: "/jemalloc#jemalloc_profiler_sampling_rate", default: "19" }
      ],
      children: []
    },
    {
      label: "jemalloc_enable_*",
      count: 2,
      settings: [
        { name: "jemalloc_enable_background_threads", path: "/jemalloc-enable#jemalloc_enable_background_threads", default: "1" },
        { name: "jemalloc_enable_global_profiler", path: "/jemalloc-enable#jemalloc_enable_global_profiler", default: "0" }
      ],
      children: []
    },
    {
      label: "jemalloc_flush_*",
      count: 3,
      settings: [
        { name: "jemalloc_flush_profile_interval_bytes", path: "/jemalloc-flush#jemalloc_flush_profile_interval_bytes", default: "0" },
        { name: "jemalloc_flush_profile_on_memory_exceeded", path: "/jemalloc-flush#jemalloc_flush_profile_on_memory_exceeded", default: "0" },
        { name: "jemalloc_flush_profile_on_memory_exceeded_interval", path: "/jemalloc-flush#jemalloc_flush_profile_on_memory_exceeded_interval", default: "0" }
      ],
      children: []
    },
    {
      label: "keeper_*",
      count: 2,
      settings: [
        { name: "keeper_hosts", path: "/keeper#keeper_hosts", default: '""' },
        { name: "keeper_multiread_batch_size", path: "/keeper#keeper_multiread_batch_size", default: "10000" }
      ],
      children: []
    },
    {
      label: "keeper_server.socket_*",
      count: 2,
      settings: [
        { name: "keeper_server.socket_receive_timeout_sec", path: "/keeper-server-socket#keeper_server.socket_receive_timeout_sec", default: "300" },
        { name: "keeper_server.socket_send_timeout_sec", path: "/keeper-server-socket#keeper_server.socket_send_timeout_sec", default: "300" }
      ],
      children: []
    },
    { label: "license_*", count: 1, settings: [{ name: "license_public_key_for_testing", path: "/license#license_public_key_for_testing", default: '""' }], children: [] },
    {
      label: "listen_*",
      count: 4,
      settings: [
        { name: "listen_backlog", path: "/listen#listen_backlog", default: "4096" },
        { name: "listen_host", path: "/listen#listen_host" },
        { name: "listen_reuse_port", path: "/listen#listen_reuse_port", default: "0" },
        { name: "listen_try", path: "/listen#listen_try", default: "0" }
      ],
      children: []
    },
    {
      label: "load_marks_*",
      count: 2,
      settings: [
        { name: "load_marks_threadpool_pool_size", path: "/load-marks#load_marks_threadpool_pool_size", default: "50" },
        { name: "load_marks_threadpool_queue_size", path: "/load-marks#load_marks_threadpool_queue_size", default: "10000" }
      ],
      children: []
    },
    {
      label: "logger.async_*",
      count: 2,
      settings: [
        { name: "logger.async", path: "/logger-async#logger.async", default: "1" },
        { name: "logger.async_queue_max_size", path: "/logger-async#logger.async_queue_max_size", default: "65536" }
      ],
      children: []
    },
    {
      label: "logger.console_*",
      count: 2,
      settings: [
        { name: "logger.console", path: "/logger-console#logger.console", default: "0" },
        { name: "logger.console_log_level", path: "/logger-console#logger.console_log_level", default: "trace" }
      ],
      children: []
    },
    {
      label: "mark_cache_*",
      count: 4,
      settings: [
        { name: "mark_cache_policy", path: "/mark-cache#mark_cache_policy", default: "SLRU" },
        { name: "mark_cache_prewarm_ratio", path: "/mark-cache#mark_cache_prewarm_ratio", default: "0.95" },
        { name: "mark_cache_size", path: "/mark-cache#mark_cache_size", default: "5368709120" },
        { name: "mark_cache_size_ratio", path: "/mark-cache#mark_cache_size_ratio", default: "0.5" }
      ],
      children: []
    },
    {
      label: "max_*",
      count: 32,
      settings: [
        { name: "max_active_parts_loading_thread_pool_size", path: "/max#max_active_parts_loading_thread_pool_size", default: "64" },
        { name: "max_authentication_methods_per_user", path: "/max#max_authentication_methods_per_user", default: "100" },
        { name: "max_backup_bandwidth_for_server", path: "/max#max_backup_bandwidth_for_server", default: "0" },
        { name: "max_bcrypt_workfactor", path: "/max#max_bcrypt_workfactor", default: "16" },
        { name: "max_build_vector_similarity_index_thread_pool_size", path: "/max#max_build_vector_similarity_index_thread_pool_size", default: "16" },
        { name: "max_cache_dictionary_update_thread_pool_size", path: "/max#max_cache_dictionary_update_thread_pool_size", default: "1000" },
        { name: "max_connections", path: "/max#max_connections", default: "4096" },
        { name: "max_entries_for_hash_table_stats", path: "/max#max_entries_for_hash_table_stats", default: "10000" },
        { name: "max_fetch_partition_thread_pool_size", path: "/max#max_fetch_partition_thread_pool_size", default: "64" },
        { name: "max_held_snapshots", path: "/max#max_held_snapshots", default: "0" },
        { name: "max_http_index_page_size", path: "/max#max_http_index_page_size", default: "10485760" },
        { name: "max_iceberg_manifest_decode_thread_pool_free_size", path: "/max#max_iceberg_manifest_decode_thread_pool_free_size", default: "0" },
        { name: "max_iceberg_manifest_decode_thread_pool_size", path: "/max#max_iceberg_manifest_decode_thread_pool_size", default: "100" },
        { name: "max_index_analysis_thread_pool_free_size", path: "/max#max_index_analysis_thread_pool_free_size", default: "0" },
        { name: "max_index_analysis_thread_pool_size", path: "/max#max_index_analysis_thread_pool_size", default: "0" },
        { name: "max_keep_alive_requests", path: "/max#max_keep_alive_requests", default: "10000" },
        { name: "max_materialized_views_count_for_table", path: "/max#max_materialized_views_count_for_table", default: "0" },
        { name: "max_merges_bandwidth_for_server", path: "/max#max_merges_bandwidth_for_server", default: "0" },
        { name: "max_mutations_bandwidth_for_server", path: "/max#max_mutations_bandwidth_for_server", default: "0" },
        { name: "max_open_files", path: "/max#max_open_files", default: "0" },
        { name: "max_os_cpu_wait_time_ratio_to_drop_connection", path: "/max#max_os_cpu_wait_time_ratio_to_drop_connection", default: "0" },
        { name: "max_outdated_parts_loading_thread_pool_size", path: "/max#max_outdated_parts_loading_thread_pool_size", default: "32" },
        { name: "max_part_num_to_warn", path: "/max#max_part_num_to_warn", default: "100000" },
        { name: "max_partition_size_to_drop", path: "/max#max_partition_size_to_drop", default: "50000000000" },
        { name: "max_parts_cleaning_thread_pool_size", path: "/max#max_parts_cleaning_thread_pool_size", default: "128" },
        { name: "max_per_cpu_untracked_memory", path: "/max#max_per_cpu_untracked_memory", default: "8388608" },
        { name: "max_session_timeout", path: "/max#max_session_timeout" },
        { name: "max_shared_merge_tree_cache_hints_thread_pool_size", path: "/max#max_shared_merge_tree_cache_hints_thread_pool_size", default: "128" },
        { name: "max_temporary_data_on_disk_size", path: "/max#max_temporary_data_on_disk_size", default: "0" },
        { name: "max_unexpected_parts_loading_thread_pool_size", path: "/max#max_unexpected_parts_loading_thread_pool_size", default: "8" },
        { name: "max_waiting_queries", path: "/max#max_waiting_queries", default: "0" },
        { name: "max_zookeeper_pooled_connections", path: "/max#max_zookeeper_pooled_connections", default: "0" }
      ],
      children: []
    },
    {
      label: "max_backups_*",
      count: 2,
      settings: [
        { name: "max_backups_io_thread_pool_free_size", path: "/max-backups#max_backups_io_thread_pool_free_size", default: "0" },
        { name: "max_backups_io_thread_pool_size", path: "/max-backups#max_backups_io_thread_pool_size", default: "1000" }
      ],
      children: []
    },
    {
      label: "max_concurrent_*",
      count: 3,
      settings: [
        { name: "max_concurrent_insert_queries", path: "/max-concurrent#max_concurrent_insert_queries", default: "0" },
        { name: "max_concurrent_queries", path: "/max-concurrent#max_concurrent_queries", default: "0" },
        { name: "max_concurrent_select_queries", path: "/max-concurrent#max_concurrent_select_queries", default: "0" }
      ],
      children: []
    },
    {
      label: "max_database_*",
      count: 3,
      settings: [
        { name: "max_database_num_to_throw", path: "/max-database#max_database_num_to_throw", default: "0" },
        { name: "max_database_num_to_warn", path: "/max-database#max_database_num_to_warn", default: "1000" },
        { name: "max_database_replicated_create_table_thread_pool_size", path: "/max-database#max_database_replicated_create_table_thread_pool_size", default: "1" }
      ],
      children: []
    },
    {
      label: "max_dictionary_*",
      count: 2,
      settings: [
        { name: "max_dictionary_num_to_throw", path: "/max-dictionary#max_dictionary_num_to_throw", default: "0" },
        { name: "max_dictionary_num_to_warn", path: "/max-dictionary#max_dictionary_num_to_warn", default: "1000" }
      ],
      children: []
    },
    {
      label: "max_distributed_*",
      count: 2,
      settings: [
        { name: "max_distributed_cache_read_bandwidth_for_server", path: "/max-distributed#max_distributed_cache_read_bandwidth_for_server", default: "0" },
        { name: "max_distributed_cache_write_bandwidth_for_server", path: "/max-distributed#max_distributed_cache_write_bandwidth_for_server", default: "0" }
      ],
      children: []
    },
    {
      label: "max_format_*",
      count: 2,
      settings: [
        { name: "max_format_parsing_thread_pool_free_size", path: "/max-format#max_format_parsing_thread_pool_free_size", default: "0" },
        { name: "max_format_parsing_thread_pool_size", path: "/max-format#max_format_parsing_thread_pool_size", default: "100" }
      ],
      children: []
    },
    {
      label: "max_io_*",
      count: 2,
      settings: [
        { name: "max_io_thread_pool_free_size", path: "/max-io#max_io_thread_pool_free_size", default: "0" },
        { name: "max_io_thread_pool_size", path: "/max-io#max_io_thread_pool_size", default: "100" }
      ],
      children: []
    },
    {
      label: "max_local_*",
      count: 2,
      settings: [
        { name: "max_local_read_bandwidth_for_server", path: "/max-local#max_local_read_bandwidth_for_server", default: "0" },
        { name: "max_local_write_bandwidth_for_server", path: "/max-local#max_local_write_bandwidth_for_server", default: "0" }
      ],
      children: []
    },
    {
      label: "max_named_*",
      count: 2,
      settings: [
        { name: "max_named_collection_num_to_throw", path: "/max-named#max_named_collection_num_to_throw", default: "0" },
        { name: "max_named_collection_num_to_warn", path: "/max-named#max_named_collection_num_to_warn", default: "1000" }
      ],
      children: []
    },
    {
      label: "max_pending_*",
      count: 2,
      settings: [
        { name: "max_pending_mutations_execution_time_to_warn", path: "/max-pending#max_pending_mutations_execution_time_to_warn", default: "86400" },
        { name: "max_pending_mutations_to_warn", path: "/max-pending#max_pending_mutations_to_warn", default: "500" }
      ],
      children: []
    },
    {
      label: "max_prefixes_*",
      count: 2,
      settings: [
        { name: "max_prefixes_deserialization_thread_pool_free_size", path: "/max-prefixes#max_prefixes_deserialization_thread_pool_free_size", default: "0" },
        { name: "max_prefixes_deserialization_thread_pool_size", path: "/max-prefixes#max_prefixes_deserialization_thread_pool_size", default: "100" }
      ],
      children: []
    },
    {
      label: "max_remote_*",
      count: 3,
      settings: [
        { name: "max_remote_read_connections", path: "/max-remote#max_remote_read_connections", default: "1000" },
        { name: "max_remote_read_network_bandwidth_for_server", path: "/max-remote#max_remote_read_network_bandwidth_for_server", default: "0" },
        { name: "max_remote_write_network_bandwidth_for_server", path: "/max-remote#max_remote_write_network_bandwidth_for_server", default: "0" }
      ],
      children: []
    },
    {
      label: "max_replicated_*",
      count: 3,
      settings: [
        { name: "max_replicated_fetches_network_bandwidth_for_server", path: "/max-replicated#max_replicated_fetches_network_bandwidth_for_server", default: "0" },
        { name: "max_replicated_sends_network_bandwidth_for_server", path: "/max-replicated#max_replicated_sends_network_bandwidth_for_server", default: "0" },
        { name: "max_replicated_table_num_to_throw", path: "/max-replicated#max_replicated_table_num_to_throw", default: "0" }
      ],
      children: []
    },
    {
      label: "max_server_memory_usage_*",
      count: 2,
      settings: [
        { name: "max_server_memory_usage", path: "/max-server-memory-usage#max_server_memory_usage", default: "0" },
        { name: "max_server_memory_usage_to_ram_ratio", path: "/max-server-memory-usage#max_server_memory_usage_to_ram_ratio", default: "0.9" }
      ],
      children: []
    },
    {
      label: "max_snapshot_*",
      count: 2,
      settings: [
        { name: "max_snapshot_commit_thread_pool_free_size", path: "/max-snapshot#max_snapshot_commit_thread_pool_free_size", default: "0" },
        { name: "max_snapshot_commit_thread_pool_size", path: "/max-snapshot#max_snapshot_commit_thread_pool_size", default: "16" }
      ],
      children: []
    },
    {
      label: "max_table_*",
      count: 3,
      settings: [
        { name: "max_table_num_to_throw", path: "/max-table#max_table_num_to_throw", default: "0" },
        { name: "max_table_num_to_warn", path: "/max-table#max_table_num_to_warn", default: "5000" },
        { name: "max_table_size_to_drop", path: "/max-table#max_table_size_to_drop", default: "50000000000" }
      ],
      children: []
    },
    {
      label: "max_thread_*",
      count: 2,
      settings: [
        { name: "max_thread_pool_free_size", path: "/max-thread#max_thread_pool_free_size", default: "1000" },
        { name: "max_thread_pool_size", path: "/max-thread#max_thread_pool_size", default: "10000" }
      ],
      children: []
    },
    {
      label: "max_view_*",
      count: 2,
      settings: [
        { name: "max_view_num_to_throw", path: "/max-view#max_view_num_to_throw", default: "0" },
        { name: "max_view_num_to_warn", path: "/max-view#max_view_num_to_warn", default: "10000" }
      ],
      children: []
    },
    {
      label: "memory_worker_*",
      count: 8,
      settings: [
        { name: "memory_worker_correct_memory_tracker", path: "/memory-worker#memory_worker_correct_memory_tracker", default: "1" },
        { name: "memory_worker_decay_adjustment_period_ms", path: "/memory-worker#memory_worker_decay_adjustment_period_ms", default: "5000" },
        { name: "memory_worker_dynamic_hard_limit", path: "/memory-worker#memory_worker_dynamic_hard_limit", default: "1" },
        { name: "memory_worker_period_ms", path: "/memory-worker#memory_worker_period_ms", default: "0" },
        { name: "memory_worker_purge_dirty_pages_threshold_ratio", path: "/memory-worker#memory_worker_purge_dirty_pages_threshold_ratio", default: "0.2" },
        { name: "memory_worker_purge_total_memory_threshold_ratio", path: "/memory-worker#memory_worker_purge_total_memory_threshold_ratio", default: "0.9" },
        { name: "memory_worker_rss_speculative_reserve_ratio", path: "/memory-worker#memory_worker_rss_speculative_reserve_ratio", default: "1" },
        { name: "memory_worker_use_cgroup", path: "/memory-worker#memory_worker_use_cgroup", default: "1" }
      ],
      children: []
    },
    {
      label: "merge_*",
      count: 2,
      settings: [
        { name: "merge_tree", path: "/merge#merge_tree" },
        { name: "merge_workload", path: "/merge#merge_workload", default: "default" }
      ],
      children: []
    },
    {
      label: "merges_mutations_*",
      count: 2,
      settings: [
        { name: "merges_mutations_memory_usage_soft_limit", path: "/merges-mutations#merges_mutations_memory_usage_soft_limit", default: "0" },
        { name: "merges_mutations_memory_usage_to_ram_ratio", path: "/merges-mutations#merges_mutations_memory_usage_to_ram_ratio", default: "0.5" }
      ],
      children: []
    },
    {
      label: "min_*",
      count: 3,
      settings: [
        { name: "min_allocation_size_to_log_stack_trace", path: "/min#min_allocation_size_to_log_stack_trace", default: "0" },
        { name: "min_allocation_size_to_throw_on_memory_limit", path: "/min#min_allocation_size_to_throw_on_memory_limit", default: "0" },
        { name: "min_os_cpu_wait_time_ratio_to_drop_connection", path: "/min#min_os_cpu_wait_time_ratio_to_drop_connection", default: "0" }
      ],
      children: []
    },
    {
      label: "mlock_executable_*",
      count: 2,
      settings: [
        { name: "mlock_executable", path: "/mlock-executable#mlock_executable", default: "0" },
        { name: "mlock_executable_min_total_memory_amount_bytes", path: "/mlock-executable#mlock_executable_min_total_memory_amount_bytes", default: "5000000000" }
      ],
      children: []
    },
    {
      label: "mysql_*",
      count: 2,
      settings: [
        { name: "mysql_port", path: "/mysql#mysql_port" },
        { name: "mysql_require_secure_transport", path: "/mysql#mysql_require_secure_transport", default: "0" }
      ],
      children: []
    },
    {
      label: "oom_canary_*",
      count: 6,
      settings: [
        { name: "oom_canary_enable", path: "/oom-canary#oom_canary_enable", default: "0" },
        { name: "oom_canary_initial_backoff_seconds", path: "/oom-canary#oom_canary_initial_backoff_seconds", default: "1" },
        { name: "oom_canary_max_backoff_seconds", path: "/oom-canary#oom_canary_max_backoff_seconds", default: "60" },
        { name: "oom_canary_max_rapid_relaunches", path: "/oom-canary#oom_canary_max_rapid_relaunches", default: "10" },
        { name: "oom_canary_relaunch", path: "/oom-canary#oom_canary_relaunch", default: "1" },
        { name: "oom_canary_size", path: "/oom-canary#oom_canary_size", default: "104857600" }
      ],
      children: []
    },
    {
      label: "openSSL.client.requireTLSv1_*",
      count: 3,
      settings: [
        { name: "openSSL.client.requireTLSv1", path: "/openssl-client-requiretlsv1#openssl.client.requiretlsv1", default: "0" },
        { name: "openSSL.client.requireTLSv1_1", path: "/openssl-client-requiretlsv1#openssl.client.requiretlsv1_1", default: "0" },
        { name: "openSSL.client.requireTLSv1_2", path: "/openssl-client-requiretlsv1#openssl.client.requiretlsv1_2", default: "0" }
      ],
      children: []
    },
    {
      label: "openSSL.server.requireTLSv1_*",
      count: 3,
      settings: [
        { name: "openSSL.server.requireTLSv1", path: "/openssl-server-requiretlsv1#openssl.server.requiretlsv1", default: "0" },
        { name: "openSSL.server.requireTLSv1_1", path: "/openssl-server-requiretlsv1#openssl.server.requiretlsv1_1", default: "0" },
        { name: "openSSL.server.requireTLSv1_2", path: "/openssl-server-requiretlsv1#openssl.server.requiretlsv1_2", default: "0" }
      ],
      children: []
    },
    {
      label: "os_*",
      count: 2,
      settings: [
        { name: "os_collect_psi_metrics", path: "/os#os_collect_psi_metrics", default: "1" },
        { name: "os_cpu_busy_time_threshold", path: "/os#os_cpu_busy_time_threshold", default: "1000000" }
      ],
      children: []
    },
    {
      label: "os_threads_*",
      count: 3,
      settings: [
        { name: "os_threads_nice_value_distributed_cache_tcp_handler", path: "/os-threads#os_threads_nice_value_distributed_cache_tcp_handler", default: "0" },
        { name: "os_threads_nice_value_merge_mutate", path: "/os-threads#os_threads_nice_value_merge_mutate", default: "0" },
        { name: "os_threads_nice_value_zookeeper_client_send_receive", path: "/os-threads#os_threads_nice_value_zookeeper_client_send_receive", default: "0" }
      ],
      children: []
    },
    {
      label: "page_cache_*",
      count: 7,
      settings: [
        { name: "page_cache_free_memory_ratio", path: "/page-cache#page_cache_free_memory_ratio", default: "0.15" },
        { name: "page_cache_history_window_ms", path: "/page-cache#page_cache_history_window_ms", default: "1000" },
        { name: "page_cache_max_size", path: "/page-cache#page_cache_max_size", default: "0" },
        { name: "page_cache_min_size", path: "/page-cache#page_cache_min_size", default: "104857600" },
        { name: "page_cache_policy", path: "/page-cache#page_cache_policy", default: "SLRU" },
        { name: "page_cache_shards", path: "/page-cache#page_cache_shards", default: "4" },
        { name: "page_cache_size_ratio", path: "/page-cache#page_cache_size_ratio", default: "0.5" }
      ],
      children: []
    },
    {
      label: "paimon_metadata_*",
      count: 4,
      settings: [
        { name: "paimon_metadata_files_cache_max_entries", path: "/paimon-metadata#paimon_metadata_files_cache_max_entries", default: "1000" },
        { name: "paimon_metadata_files_cache_policy", path: "/paimon-metadata#paimon_metadata_files_cache_policy", default: "SLRU" },
        { name: "paimon_metadata_files_cache_size", path: "/paimon-metadata#paimon_metadata_files_cache_size", default: "1073741824" },
        { name: "paimon_metadata_files_cache_size_ratio", path: "/paimon-metadata#paimon_metadata_files_cache_size_ratio", default: "0.5" }
      ],
      children: []
    },
    {
      label: "parquet_metadata_*",
      count: 4,
      settings: [
        { name: "parquet_metadata_cache_max_entries", path: "/parquet-metadata#parquet_metadata_cache_max_entries", default: "5000" },
        { name: "parquet_metadata_cache_policy", path: "/parquet-metadata#parquet_metadata_cache_policy", default: "SLRU" },
        { name: "parquet_metadata_cache_size", path: "/parquet-metadata#parquet_metadata_cache_size", default: "536870912" },
        { name: "parquet_metadata_cache_size_ratio", path: "/parquet-metadata#parquet_metadata_cache_size_ratio", default: "0.5" }
      ],
      children: []
    },
    {
      label: "parts_kill_delay_period_*",
      count: 2,
      settings: [
        { name: "parts_kill_delay_period", path: "/parts-kill-delay-period#parts_kill_delay_period", default: "30" },
        { name: "parts_kill_delay_period_random_add", path: "/parts-kill-delay-period#parts_kill_delay_period_random_add", default: "10" }
      ],
      children: []
    },
    {
      label: "parts_killer_*",
      count: 2,
      settings: [
        { name: "parts_killer_max_condemned_parts_per_batch", path: "/parts-killer#parts_killer_max_condemned_parts_per_batch", default: "100000" },
        { name: "parts_killer_pool_size", path: "/parts-killer#parts_killer_pool_size", default: "128" }
      ],
      children: []
    },
    {
      label: "postgresql_*",
      count: 2,
      settings: [
        { name: "postgresql_port", path: "/postgresql#postgresql_port" },
        { name: "postgresql_require_secure_transport", path: "/postgresql#postgresql_require_secure_transport", default: "0" }
      ],
      children: []
    },
    {
      label: "prefetch_threadpool_*",
      count: 2,
      settings: [
        { name: "prefetch_threadpool_pool_size", path: "/prefetch-threadpool#prefetch_threadpool_pool_size", default: "100" },
        { name: "prefetch_threadpool_queue_size", path: "/prefetch-threadpool#prefetch_threadpool_queue_size", default: "10000" }
      ],
      children: []
    },
    {
      label: "primary_index_*",
      count: 4,
      settings: [
        { name: "primary_index_cache_policy", path: "/primary-index#primary_index_cache_policy", default: "SLRU" },
        { name: "primary_index_cache_prewarm_ratio", path: "/primary-index#primary_index_cache_prewarm_ratio", default: "0.95" },
        { name: "primary_index_cache_size", path: "/primary-index#primary_index_cache_size", default: "5368709120" },
        { name: "primary_index_cache_size_ratio", path: "/primary-index#primary_index_cache_size_ratio", default: "0.5" }
      ],
      children: []
    },
    {
      label: "query_*",
      count: 7,
      settings: [
        { name: "query_cache", path: "/query#query_cache" },
        { name: "query_log", path: "/query#query_log" },
        { name: "query_masking_rules", path: "/query#query_masking_rules" },
        { name: "query_metric_log", path: "/query#query_metric_log" },
        { name: "query_slot_admission_uses_priority", path: "/query#query_slot_admission_uses_priority", default: "1" },
        { name: "query_thread_log", path: "/query#query_thread_log" },
        { name: "query_views_log", path: "/query#query_views_log" }
      ],
      children: []
    },
    {
      label: "query_cache.max_*",
      count: 4,
      settings: [
        { name: "query_cache.max_entries", path: "/query-cache-max#query_cache.max_entries", default: "1024" },
        { name: "query_cache.max_entry_size_in_bytes", path: "/query-cache-max#query_cache.max_entry_size_in_bytes", default: "1048576" },
        { name: "query_cache.max_entry_size_in_rows", path: "/query-cache-max#query_cache.max_entry_size_in_rows", default: "30000000" },
        { name: "query_cache.max_size_in_bytes", path: "/query-cache-max#query_cache.max_size_in_bytes", default: "1073741824" }
      ],
      children: []
    },
    {
      label: "query_condition_*",
      count: 3,
      settings: [
        { name: "query_condition_cache_policy", path: "/query-condition#query_condition_cache_policy", default: "SLRU" },
        { name: "query_condition_cache_size", path: "/query-condition#query_condition_cache_size", default: "104857600" },
        { name: "query_condition_cache_size_ratio", path: "/query-condition#query_condition_cache_size_ratio", default: "0.5" }
      ],
      children: []
    },
    {
      label: "reader_executor_*",
      count: 3,
      settings: [
        { name: "reader_executor_memory_pressure_critical_level_pct", path: "/reader-executor#reader_executor_memory_pressure_critical_level_pct", default: "95" },
        { name: "reader_executor_memory_pressure_elevated_level_pct", path: "/reader-executor#reader_executor_memory_pressure_elevated_level_pct", default: "75" },
        { name: "reader_executor_memory_pressure_high_level_pct", path: "/reader-executor#reader_executor_memory_pressure_high_level_pct", default: "90" }
      ],
      children: []
    },
    {
      label: "remote_*",
      count: 2,
      settings: [
        { name: "remote_servers", path: "/remote#remote_servers" },
        { name: "remote_url_allow_hosts", path: "/remote#remote_url_allow_hosts" }
      ],
      children: []
    },
    {
      label: "replicated_fetches_*",
      count: 3,
      settings: [
        { name: "replicated_fetches_http_connection_timeout", path: "/replicated-fetches#replicated_fetches_http_connection_timeout", default: "0" },
        { name: "replicated_fetches_http_receive_timeout", path: "/replicated-fetches#replicated_fetches_http_receive_timeout", default: "0" },
        { name: "replicated_fetches_http_send_timeout", path: "/replicated-fetches#replicated_fetches_http_send_timeout", default: "0" }
      ],
      children: []
    },
    {
      label: "s3_*",
      count: 5,
      settings: [
        { name: "s3_allow_server_credentials_for_system_table_disks", path: "/s3#s3_allow_server_credentials_for_system_table_disks", default: "0" },
        { name: "s3_credentials_provider_max_cache_size", path: "/s3#s3_credentials_provider_max_cache_size", default: "100" },
        { name: "s3_load_table_anonymously_if_credentials_restricted", path: "/s3#s3_load_table_anonymously_if_credentials_restricted", default: "1" },
        { name: "s3_max_redirects", path: "/s3#s3_max_redirects", default: "10" },
        { name: "s3_retry_attempts", path: "/s3#s3_retry_attempts", default: "500" }
      ],
      children: []
    },
    {
      label: "s3queue_*",
      count: 2,
      settings: [
        { name: "s3queue_disable_streaming", path: "/s3queue#s3queue_disable_streaming", default: "0" },
        { name: "s3queue_log", path: "/s3queue#s3queue_log" }
      ],
      children: []
    },
    {
      label: "show_*",
      count: 2,
      settings: [
        { name: "show_addresses_in_stack_traces", path: "/show#show_addresses_in_stack_traces", default: "1" },
        { name: "show_license_expiration_warnings", path: "/show#show_license_expiration_warnings", default: "1" }
      ],
      children: []
    },
    {
      label: "shutdown_wait_*",
      count: 3,
      settings: [
        { name: "shutdown_wait_backups_and_restores", path: "/shutdown-wait#shutdown_wait_backups_and_restores", default: "1" },
        { name: "shutdown_wait_unfinished", path: "/shutdown-wait#shutdown_wait_unfinished", default: "120" },
        { name: "shutdown_wait_unfinished_queries", path: "/shutdown-wait#shutdown_wait_unfinished_queries", default: "0" }
      ],
      children: []
    },
    {
      label: "skip_*",
      count: 2,
      settings: [
        { name: "skip_binary_checksum_checks", path: "/skip#skip_binary_checksum_checks", default: "0" },
        { name: "skip_check_for_incorrect_settings", path: "/skip#skip_check_for_incorrect_settings", default: "0" }
      ],
      children: []
    },
    {
      label: "snapshot_cleaner_*",
      count: 3,
      settings: [
        { name: "snapshot_cleaner_max_replicas", path: "/snapshot-cleaner#snapshot_cleaner_max_replicas", default: "3" },
        { name: "snapshot_cleaner_period", path: "/snapshot-cleaner#snapshot_cleaner_period", default: "3600" },
        { name: "snapshot_cleaner_pool_size", path: "/snapshot-cleaner#snapshot_cleaner_pool_size", default: "128" }
      ],
      children: []
    },
    {
      label: "startup_*",
      count: 2,
      settings: [
        { name: "startup_mv_delay_ms", path: "/startup#startup_mv_delay_ms", default: "0" },
        { name: "startup_scripts.throw_on_error", path: "/startup#startup_scripts.throw_on_error", default: "0" }
      ],
      children: []
    },
    {
      label: "statistics_cache_*",
      count: 4,
      settings: [
        { name: "statistics_cache_policy", path: "/statistics-cache#statistics_cache_policy", default: "SLRU" },
        { name: "statistics_cache_prewarm_ratio", path: "/statistics-cache#statistics_cache_prewarm_ratio", default: "0.95" },
        { name: "statistics_cache_size", path: "/statistics-cache#statistics_cache_size", default: "1073741824" },
        { name: "statistics_cache_size_ratio", path: "/statistics-cache#statistics_cache_size_ratio", default: "0.5" }
      ],
      children: []
    },
    {
      label: "storage_*",
      count: 3,
      settings: [
        { name: "storage_configuration", path: "/storage#storage_configuration" },
        { name: "storage_metadata_write_full_object_key", path: "/storage#storage_metadata_write_full_object_key", default: "1" },
        { name: "storage_shared_set_join_use_inner_uuid", path: "/storage#storage_shared_set_join_use_inner_uuid", default: "1" }
      ],
      children: []
    },
    {
      label: "storage_connections_*",
      count: 6,
      settings: [
        { name: "storage_connections_hard_limit", path: "/storage-connections#storage_connections_hard_limit", default: "200000" },
        { name: "storage_connections_rcvbuf", path: "/storage-connections#storage_connections_rcvbuf", default: "0" },
        { name: "storage_connections_sndbuf", path: "/storage-connections#storage_connections_sndbuf", default: "0" },
        { name: "storage_connections_soft_limit", path: "/storage-connections#storage_connections_soft_limit", default: "100" },
        { name: "storage_connections_store_limit", path: "/storage-connections#storage_connections_store_limit", default: "1000" },
        { name: "storage_connections_warn_limit", path: "/storage-connections#storage_connections_warn_limit", default: "500" }
      ],
      children: []
    },
    {
      label: "streaming_exchange_*",
      count: 2,
      settings: [
        { name: "streaming_exchange_rcvbuf", path: "/streaming-exchange#streaming_exchange_rcvbuf", default: "0" },
        { name: "streaming_exchange_sndbuf", path: "/streaming-exchange#streaming_exchange_sndbuf", default: "0" }
      ],
      children: []
    },
    {
      label: "tables_loader_*",
      count: 2,
      settings: [
        { name: "tables_loader_background_pool_size", path: "/tables-loader#tables_loader_background_pool_size", default: "0" },
        { name: "tables_loader_foreground_pool_size", path: "/tables-loader#tables_loader_foreground_pool_size", default: "0" }
      ],
      children: []
    },
    {
      label: "tcp_close_*",
      count: 2,
      settings: [
        { name: "tcp_close_connection_after_queries_num", path: "/tcp-close#tcp_close_connection_after_queries_num", default: "0" },
        { name: "tcp_close_connection_after_queries_seconds", path: "/tcp-close#tcp_close_connection_after_queries_seconds", default: "0" }
      ],
      children: []
    },
    {
      label: "tcp_port_*",
      count: 2,
      settings: [
        { name: "tcp_port", path: "/tcp-port#tcp_port" },
        { name: "tcp_port_secure", path: "/tcp-port#tcp_port_secure", default: "9440" }
      ],
      children: []
    },
    {
      label: "temporary_data_*",
      count: 2,
      settings: [
        { name: "temporary_data_in_cache", path: "/temporary-data#temporary_data_in_cache", default: '""' },
        { name: "temporary_data_in_distributed_cache", path: "/temporary-data#temporary_data_in_distributed_cache", default: "0" }
      ],
      children: []
    },
    {
      label: "text_index_*",
      count: 12,
      settings: [
        { name: "text_index_header_cache_max_entries", path: "/text-index#text_index_header_cache_max_entries", default: "100000" },
        { name: "text_index_header_cache_policy", path: "/text-index#text_index_header_cache_policy", default: "SLRU" },
        { name: "text_index_header_cache_size", path: "/text-index#text_index_header_cache_size", default: "1073741824" },
        { name: "text_index_header_cache_size_ratio", path: "/text-index#text_index_header_cache_size_ratio", default: "0.5" },
        { name: "text_index_postings_cache_max_entries", path: "/text-index#text_index_postings_cache_max_entries", default: "1000000" },
        { name: "text_index_postings_cache_policy", path: "/text-index#text_index_postings_cache_policy", default: "SLRU" },
        { name: "text_index_postings_cache_size", path: "/text-index#text_index_postings_cache_size", default: "2147483648" },
        { name: "text_index_postings_cache_size_ratio", path: "/text-index#text_index_postings_cache_size_ratio", default: "0.5" },
        { name: "text_index_tokens_cache_max_entries", path: "/text-index#text_index_tokens_cache_max_entries", default: "1000000" },
        { name: "text_index_tokens_cache_policy", path: "/text-index#text_index_tokens_cache_policy", default: "SLRU" },
        { name: "text_index_tokens_cache_size", path: "/text-index#text_index_tokens_cache_size", default: "1073741824" },
        { name: "text_index_tokens_cache_size_ratio", path: "/text-index#text_index_tokens_cache_size_ratio", default: "0.5" }
      ],
      children: []
    },
    {
      label: "threadpool_local_*",
      count: 2,
      settings: [
        { name: "threadpool_local_fs_reader_pool_size", path: "/threadpool-local#threadpool_local_fs_reader_pool_size", default: "100" },
        { name: "threadpool_local_fs_reader_queue_size", path: "/threadpool-local#threadpool_local_fs_reader_queue_size", default: "10000" }
      ],
      children: []
    },
    {
      label: "threadpool_remote_*",
      count: 2,
      settings: [
        { name: "threadpool_remote_fs_reader_pool_size", path: "/threadpool-remote#threadpool_remote_fs_reader_pool_size", default: "250" },
        { name: "threadpool_remote_fs_reader_queue_size", path: "/threadpool-remote#threadpool_remote_fs_reader_queue_size", default: "10000" }
      ],
      children: []
    },
    {
      label: "threadpool_writer_*",
      count: 2,
      settings: [
        { name: "threadpool_writer_pool_size", path: "/threadpool-writer#threadpool_writer_pool_size", default: "100" },
        { name: "threadpool_writer_queue_size", path: "/threadpool-writer#threadpool_writer_queue_size", default: "10000" }
      ],
      children: []
    },
    {
      label: "tmp_*",
      count: 2,
      settings: [
        { name: "tmp_path", path: "/tmp#tmp_path", default: "/var/lib/clickhouse/tmp/" },
        { name: "tmp_policy", path: "/tmp#tmp_policy", default: '""' }
      ],
      children: []
    },
    {
      label: "top_level_*",
      count: 2,
      settings: [
        { name: "top_level_domains_list", path: "/top-level#top_level_domains_list" },
        { name: "top_level_domains_path", path: "/top-level#top_level_domains_path", default: "/var/lib/clickhouse/top_level_domains/" }
      ],
      children: []
    },
    {
      label: "total_memory_*",
      count: 4,
      settings: [
        { name: "total_memory_profiler_sample_max_allocation_size", path: "/total-memory#total_memory_profiler_sample_max_allocation_size", default: "0" },
        { name: "total_memory_profiler_sample_min_allocation_size", path: "/total-memory#total_memory_profiler_sample_min_allocation_size", default: "0" },
        { name: "total_memory_profiler_step", path: "/total-memory#total_memory_profiler_step", default: "0" },
        { name: "total_memory_tracker_sample_probability", path: "/total-memory#total_memory_tracker_sample_probability", default: "0" }
      ],
      children: []
    },
    {
      label: "totp_*",
      count: 2,
      settings: [
        { name: "totp_track_used_codes_in_keeper", path: "/totp#totp_track_used_codes_in_keeper", default: "0" },
        { name: "totp_used_codes_keeper_path", path: "/totp#totp_used_codes_keeper_path", default: "/clickhouse/access/one_time_passwords" }
      ],
      children: []
    },
    {
      label: "uncompressed_cache_*",
      count: 3,
      settings: [
        { name: "uncompressed_cache_policy", path: "/uncompressed-cache#uncompressed_cache_policy", default: "SLRU" },
        { name: "uncompressed_cache_size", path: "/uncompressed-cache#uncompressed_cache_size", default: "0" },
        { name: "uncompressed_cache_size_ratio", path: "/uncompressed-cache#uncompressed_cache_size_ratio", default: "0.5" }
      ],
      children: []
    },
    {
      label: "unique_key_*",
      count: 9,
      settings: [
        { name: "unique_key_bitmap_cache_policy", path: "/unique-key#unique_key_bitmap_cache_policy", default: "SLRU" },
        { name: "unique_key_bitmap_cache_size_bytes", path: "/unique-key#unique_key_bitmap_cache_size_bytes", default: "1073741824" },
        { name: "unique_key_bitmap_cache_size_ratio", path: "/unique-key#unique_key_bitmap_cache_size_ratio", default: "0.5" },
        { name: "unique_key_index_cache_policy", path: "/unique-key#unique_key_index_cache_policy", default: "SLRU" },
        { name: "unique_key_index_cache_size_bytes", path: "/unique-key#unique_key_index_cache_size_bytes", default: "1073741824" },
        { name: "unique_key_index_cache_size_ratio", path: "/unique-key#unique_key_index_cache_size_ratio", default: "0.5" },
        { name: "unique_key_sst_reader_cache_policy", path: "/unique-key#unique_key_sst_reader_cache_policy", default: "SLRU" },
        { name: "unique_key_sst_reader_cache_size_bytes", path: "/unique-key#unique_key_sst_reader_cache_size_bytes", default: "1073741824" },
        { name: "unique_key_sst_reader_cache_size_ratio", path: "/unique-key#unique_key_sst_reader_cache_size_ratio", default: "0.5" }
      ],
      children: []
    },
    {
      label: "use_*",
      count: 3,
      settings: [
        { name: "use_minimalistic_part_header_in_zookeeper", path: "/use#use_minimalistic_part_header_in_zookeeper" },
        { name: "use_separate_cache_arena", path: "/use#use_separate_cache_arena", default: "1" },
        { name: "use_shared_merge_tree_log_pipeline", path: "/use#use_shared_merge_tree_log_pipeline", default: "0" }
      ],
      children: []
    },
    {
      label: "user_*",
      count: 4,
      settings: [
        { name: "user_directories", path: "/user#user_directories" },
        { name: "user_files_path", path: "/user#user_files_path", default: "/var/lib/clickhouse/user_files/" },
        { name: "user_profile_events_per_cpu", path: "/user#user_profile_events_per_cpu", default: "1" },
        { name: "user_scripts_path", path: "/user#user_scripts_path", default: "/var/lib/clickhouse/user_scripts/" }
      ],
      children: []
    },
    {
      label: "user_defined_*",
      count: 2,
      settings: [
        { name: "user_defined_executable_functions_config", path: "/user-defined#user_defined_executable_functions_config" },
        { name: "user_defined_path", path: "/user-defined#user_defined_path" }
      ],
      children: []
    },
    {
      label: "users_*",
      count: 2,
      settings: [
        { name: "users_config", path: "/users#users_config" },
        { name: "users_to_ignore_early_memory_limit_check", path: "/users#users_to_ignore_early_memory_limit_check", default: '""' }
      ],
      children: []
    },
    {
      label: "vector_similarity_*",
      count: 4,
      settings: [
        { name: "vector_similarity_index_cache_max_entries", path: "/vector-similarity#vector_similarity_index_cache_max_entries", default: "10000000" },
        { name: "vector_similarity_index_cache_policy", path: "/vector-similarity#vector_similarity_index_cache_policy", default: "SLRU" },
        { name: "vector_similarity_index_cache_size", path: "/vector-similarity#vector_similarity_index_cache_size", default: "5368709120" },
        { name: "vector_similarity_index_cache_size_ratio", path: "/vector-similarity#vector_similarity_index_cache_size_ratio", default: "0.5" }
      ],
      children: []
    },
    {
      label: "workload_*",
      count: 2,
      settings: [
        { name: "workload_path", path: "/workload#workload_path", default: "<path>/workload/" },
        { name: "workload_zookeeper_path", path: "/workload#workload_zookeeper_path" }
      ],
      children: []
    },
    {
      label: "workloads_respect_*",
      count: 2,
      settings: [
        { name: "workloads_respect_server_cpu_limit", path: "/workloads-respect#workloads_respect_server_cpu_limit", default: "0" },
        { name: "workloads_respect_server_memory_limit", path: "/workloads-respect#workloads_respect_server_memory_limit", default: "0" }
      ],
      children: []
    },
    {
      label: "zookeeper_*",
      count: 2,
      settings: [
        { name: "zookeeper", path: "/zookeeper#zookeeper" },
        { name: "zookeeper_log", path: "/zookeeper#zookeeper_log" }
      ],
      children: []
    },
    {
      label: "Autres",
      count: 138,
      settings: [
        { name: "abort_on_logical_error", path: "/other#abort_on_logical_error", default: "0" },
        { name: "ai_function_allow_sql_named_collections", path: "/other#ai_function_allow_sql_named_collections", default: "1" },
        { name: "allowed_disks_for_table_engines", path: "/other#allowed_disks_for_table_engines", default: '""' },
        { name: "apply_default_sql_security_to_streaming_tables", path: "/other#apply_default_sql_security_to_streaming_tables", default: "0" },
        { name: "auth_use_forwarded_address", path: "/other#auth_use_forwarded_address", default: "false" },
        { name: "bcrypt_workfactor", path: "/other#bcrypt_workfactor", default: "12" },
        { name: "blob_storage_log", path: "/other#blob_storage_log" },
        { name: "builtin_dictionaries_reload_interval", path: "/other#builtin_dictionaries_reload_interval" },
        { name: "cache_size_to_ram_max_ratio", path: "/other#cache_size_to_ram_max_ratio", default: "0.5" },
        { name: "cannot_allocate_thread_fault_injection_probability", path: "/other#cannot_allocate_thread_fault_injection_probability", default: "0" },
        { name: "cgroups_memory_usage_observer_wait_time", path: "/other#cgroups_memory_usage_observer_wait_time", default: "15" },
        { name: "collect_connection_metrics", path: "/other#collect_connection_metrics", default: "0" },
        { name: "compression", path: "/other#compression" },
        { name: "config-file", path: "/other#config-file", default: "config.xml" },
        { name: "config_reload_interval_ms", path: "/other#config_reload_interval_ms", default: "2000" },
        { name: "core_dump", path: "/other#core_dump" },
        { name: "crash_log", path: "/other#crash_log" },
        { name: "create_table_as_table_function_with_engine", path: "/other#create_table_as_table_function_with_engine", default: "1" },
        { name: "create_union_system_log_tables", path: "/other#create_union_system_log_tables" },
        { name: "database_atomic_delay_before_drop_table_sec", path: "/other#database_atomic_delay_before_drop_table_sec", default: "480" },
        { name: "dead_letter_queue", path: "/other#dead_letter_queue" },
        { name: "dictionary_background_reconnect_interval", path: "/other#dictionary_background_reconnect_interval", default: "1000" },
        { name: "disk_transaction_wait_for_blob_removal", path: "/other#disk_transaction_wait_for_blob_removal", default: "1" },
        { name: "display_secrets_in_show_and_select", path: "/other#display_secrets_in_show_and_select", default: "0" },
        { name: "dns_max_consecutive_failures", path: "/other#dns_max_consecutive_failures", default: "5" },
        {
          name: "dynamic_user_defined_executable_functions_path",
          path: "/other#dynamic_user_defined_executable_functions_path",
          default: "/var/lib/clickhouse/dynamic_user_defined_executable_functions/"
        },
        { name: "encryption", path: "/other#encryption" },
        { name: "enforce_keeper_component_tracking", path: "/other#enforce_keeper_component_tracking", default: "0" },
        { name: "error_log", path: "/other#error_log" },
        { name: "filesystem_caches_path", path: "/other#filesystem_caches_path", default: '""' },
        { name: "filesystem_isolation", path: "/other#filesystem_isolation", default: "disabled" },
        { name: "google_protos_path", path: "/other#google_protos_path", default: "/usr/share/clickhouse/protos/" },
        { name: "handshake_timeout_milliseconds", path: "/other#handshake_timeout_milliseconds", default: "30000" },
        { name: "hdfs.libhdfs3_conf", path: "/other#hdfs.libhdfs3_conf", default: '""' },
        { name: "hsts_max_age", path: "/other#hsts_max_age" },
        { name: "iceberg_background_schedule_pool_size", path: "/other#iceberg_background_schedule_pool_size", default: "10" },
        { name: "iceberg_manifest_decode_thread_pool_queue_size", path: "/other#iceberg_manifest_decode_thread_pool_queue_size", default: "10000" },
        { name: "ignore_empty_sql_security_in_create_view_query", path: "/other#ignore_empty_sql_security_in_create_view_query", default: "1" },
        { name: "implicit_default_workload", path: "/other#implicit_default_workload", default: "0" },
        { name: "include_from", path: "/other#include_from", default: '""' },
        { name: "index_analysis_thread_pool_queue_size", path: "/other#index_analysis_thread_pool_queue_size", default: "10000" },
        { name: "insert_deduplication_version", path: "/other#insert_deduplication_version", default: "new_unified_hash" },
        { name: "io_thread_pool_queue_size", path: "/other#io_thread_pool_queue_size", default: "10000" },
        { name: "keep_alive_timeout", path: "/other#keep_alive_timeout", default: "30" },
        { name: "ldap_servers", path: "/other#ldap_servers" },
        { name: "logger", path: "/other#logger" },
        { name: "logger.count", path: "/other#logger.count", default: "1" },
        { name: "logger.errorlog", path: "/other#logger.errorlog", default: '""' },
        { name: "logger.formatting.type", path: "/other#logger.formatting.type", default: "json" },
        { name: "logger.level", path: "/other#logger.level", default: "trace" },
        { name: "logger.log", path: "/other#logger.log", default: '""' },
        { name: "logger.max_message_size", path: "/other#logger.max_message_size", default: "1048576" },
        { name: "logger.rotation", path: "/other#logger.rotation", default: "100M" },
        { name: "logger.shutdown_level", path: "/other#logger.shutdown_level", default: '""' },
        { name: "logger.size", path: "/other#logger.size", default: "100M" },
        { name: "logger.startup_level", path: "/other#logger.startup_level", default: '""' },
        { name: "logger.stream_compress", path: "/other#logger.stream_compress", default: "0" },
        { name: "logger.syslog_level", path: "/other#logger.syslog_level", default: "trace" },
        { name: "logger.use_syslog", path: "/other#logger.use_syslog", default: "0" },
        { name: "macros", path: "/other#macros" },
        { name: "message_queue_disable_insertion", path: "/other#message_queue_disable_insertion", default: "0" },
        { name: "metric_log", path: "/other#metric_log" },
        { name: "mmap_cache_size", path: "/other#mmap_cache_size", default: "1024" },
        { name: "mutation_workload", path: "/other#mutation_workload", default: "default" },
        { name: "named_collections_storage.type", path: "/other#named_collections_storage.type", default: "local" },
        { name: "oom_score", path: "/other#oom_score", default: "0" },
        { name: "openSSL", path: "/other#openssl" },
        { name: "openSSL.client.caConfig", path: "/other#openssl.client.caconfig", default: '""' },
        { name: "openSSL.client.cacheSessions", path: "/other#openssl.client.cachesessions", default: "0" },
        { name: "openSSL.client.certificateFile", path: "/other#openssl.client.certificatefile", default: '""' },
        { name: "openSSL.client.cipherList", path: "/other#openssl.client.cipherlist", default: "ALL:!ADH:!LOW:!EXP:!MD5:!3DES:@STRENGTH" },
        { name: "openSSL.client.cipherSuites", path: "/other#openssl.client.ciphersuites", default: '""' },
        { name: "openSSL.client.disableProtocols", path: "/other#openssl.client.disableprotocols", default: '""' },
        { name: "openSSL.client.extendedVerification", path: "/other#openssl.client.extendedverification", default: "1" },
        { name: "openSSL.client.fips", path: "/other#openssl.client.fips", default: "0" },
        { name: "openSSL.client.invalidCertificateHandler.name", path: "/other#openssl.client.invalidcertificatehandler.name", default: "RejectCertificateHandler" },
        { name: "openSSL.client.loadDefaultCAFile", path: "/other#openssl.client.loaddefaultcafile", default: "1" },
        { name: "openSSL.client.preferServerCiphers", path: "/other#openssl.client.preferserverciphers", default: "0" },
        { name: "openSSL.client.privateKeyFile", path: "/other#openssl.client.privatekeyfile", default: '""' },
        { name: "openSSL.client.privateKeyPassphraseHandler.name", path: "/other#openssl.client.privatekeypassphrasehandler.name", default: "KeyConsoleHandler" },
        { name: "openSSL.client.verificationDepth", path: "/other#openssl.client.verificationdepth", default: "9" },
        { name: "openSSL.client.verificationMode", path: "/other#openssl.client.verificationmode", default: "relaxed" },
        { name: "openSSL.server.caConfig", path: "/other#openssl.server.caconfig", default: '""' },
        { name: "openSSL.server.cacheSessions", path: "/other#openssl.server.cachesessions", default: "0" },
        { name: "openSSL.server.certificateFile", path: "/other#openssl.server.certificatefile", default: '""' },
        { name: "openSSL.server.cipherList", path: "/other#openssl.server.cipherlist", default: "ALL:!ADH:!LOW:!EXP:!MD5:!3DES:@STRENGTH" },
        { name: "openSSL.server.cipherSuites", path: "/other#openssl.server.ciphersuites", default: '""' },
        { name: "openSSL.server.disableProtocols", path: "/other#openssl.server.disableprotocols", default: '""' },
        { name: "openSSL.server.extendedVerification", path: "/other#openssl.server.extendedverification", default: "0" },
        { name: "openSSL.server.fips", path: "/other#openssl.server.fips", default: "0" },
        { name: "openSSL.server.invalidCertificateHandler.name", path: "/other#openssl.server.invalidcertificatehandler.name", default: "RejectCertificateHandler" },
        { name: "openSSL.server.loadDefaultCAFile", path: "/other#openssl.server.loaddefaultcafile", default: "1" },
        { name: "openSSL.server.preferServerCiphers", path: "/other#openssl.server.preferserverciphers", default: "0" },
        { name: "openSSL.server.privateKeyFile", path: "/other#openssl.server.privatekeyfile", default: '""' },
        { name: "openSSL.server.privateKeyPassphraseHandler.name", path: "/other#openssl.server.privatekeypassphrasehandler.name", default: "KeyConsoleHandler" },
        { name: "openSSL.server.sessionCacheSize", path: "/other#openssl.server.sessioncachesize", default: "20480" },
        { name: "openSSL.server.sessionIdContext", path: "/other#openssl.server.sessionidcontext", default: "application.name" },
        { name: "openSSL.server.sessionTimeout", path: "/other#openssl.server.sessiontimeout", default: "2" },
        { name: "openSSL.server.verificationDepth", path: "/other#openssl.server.verificationdepth", default: "9" },
        { name: "openSSL.server.verificationMode", path: "/other#openssl.server.verificationmode", default: "relaxed" },
        { name: "opentelemetry_span_log", path: "/other#opentelemetry_span_log" },
        { name: "part_log", path: "/other#part_log" },
        { name: "path", path: "/other#path", default: "/var/lib/clickhouse/" },
        { name: "per_cpu_untracked_memory_thread_buffer", path: "/other#per_cpu_untracked_memory_thread_buffer", default: "32768" },
        { name: "placement", path: "/other#placement" },
        { name: "point_in_polygon_cache_size", path: "/other#point_in_polygon_cache_size", default: "268435456" },
        { name: "prefixes_deserialization_thread_pool_thread_pool_queue_size", path: "/other#prefixes_deserialization_thread_pool_thread_pool_queue_size", default: "10000" },
        { name: "prepare_system_log_tables_on_startup", path: "/other#prepare_system_log_tables_on_startup", default: "0" },
        { name: "process_query_plan_packet", path: "/other#process_query_plan_packet", default: "0" },
        { name: "processors_profile_log", path: "/other#processors_profile_log" },
        { name: "prometheus", path: "/other#prometheus" },
        { name: "prometheus.keeper_metrics_only", path: "/other#prometheus.keeper_metrics_only", default: "0" },
        { name: "proxy", path: "/other#proxy" },
        { name: "public_macros", path: "/other#public_macros", default: "replica,shard,cluster" },
        { name: "quick_startup", path: "/other#quick_startup", default: "0" },
        { name: "remap_executable", path: "/other#remap_executable", default: "0" },
        { name: "replica_group_name", path: "/other#replica_group_name", default: '""' },
        { name: "replicated_merge_tree", path: "/other#replicated_merge_tree" },
        { name: "restore_threads", path: "/other#restore_threads", default: "16" },
        { name: "seccomp", path: "/other#seccomp", default: "log" },
        { name: "send_crash_reports", path: "/other#send_crash_reports" },
        { name: "series_keeper_path", path: "/other#series_keeper_path", default: "/clickhouse/series" },
        { name: "ssh_server", path: "/other#ssh_server" },
        { name: "stream_kafka_locks_refresh_polls", path: "/other#stream_kafka_locks_refresh_polls", default: "15" },
        { name: "table_engines_require_grant", path: "/other#table_engines_require_grant", default: "false" },
        { name: "tcp_ssh_port", path: "/other#tcp_ssh_port" },
        { name: "tcp_with_proxy_allow_interserver_mode", path: "/other#tcp_with_proxy_allow_interserver_mode", default: "1" },
        { name: "text_log", path: "/other#text_log" },
        { name: "thread_pool_queue_size", path: "/other#thread_pool_queue_size", default: "10000" },
        { name: "throw_on_unknown_workload", path: "/other#throw_on_unknown_workload", default: "0" },
        { name: "timezone", path: "/other#timezone" },
        { name: "trace_log", path: "/other#trace_log" },
        { name: "url_scheme_mappers", path: "/other#url_scheme_mappers" },
        { name: "validate_tcp_client_information", path: "/other#validate_tcp_client_information", default: "0" },
        { name: "wait_dictionaries_load_at_startup", path: "/other#wait_dictionaries_load_at_startup", default: "1" },
        { name: "webassembly_udf_engine", path: "/other#webassembly_udf_engine", default: "wasmtime" },
        { name: "webterminal_allowed_origins", path: "/other#webterminal_allowed_origins", default: '""' },
        { name: "workloads_server_memory_to_spill_ratio", path: "/other#workloads_server_memory_to_spill_ratio", default: "0.8" }
      ],
      children: []
    }
  ])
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
    const settings = entry.settings.filter((setting) => matchesSearch(setting.name))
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
          <div className="min-w-max font-semibold">/server-settings</div>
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

export default ServerSettingsExplorer;