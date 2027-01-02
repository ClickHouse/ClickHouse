from abc import abstractmethod
import xml.etree.ElementTree as ET
import tempfile
import multiprocessing
import os
import random
import string
import typing

from environment import get_system_timezones
from tests.integration.helpers.cluster import ClickHouseCluster
from tests.integration.helpers.config_cluster import (
    mongo_pass,
    mysql_pass,
    nats_pass,
    nats_user,
    pg_pass,
)


def generate_xml_safe_string(length: int = 10) -> str:
    """
    Generate a random string that is safe to use as XML value content.

    Args:
        length (int): Desired length of the string (default: 10)

    Returns:
        str: Random string containing only XML-safe characters
    """
    # XML 1.0 valid characters (excluding control chars except tab, LF, CR)
    xml_safe_chars = (
        "\t\n\r"  # allowed control chars
        + string.ascii_letters
        + string.digits
        + " !\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~"  # punctuation
        + "\u0020\ud7ff\ue000-\ufffd"  # other valid Unicode ranges
    )
    # For Python 3, we need to handle the Unicode ranges properly
    # Create a list of valid characters
    valid_chars = []
    # Add basic ASCII characters
    valid_chars.extend(c for c in xml_safe_chars if ord(c) < 0xD800)
    # Add higher Unicode characters (avoid surrogates)
    valid_chars.extend(chr(c) for c in range(0xE000, 0xFFFD + 1))
    # Generate the random string
    return "".join(random.choice(valid_chars) for _ in range(length))


def threshold_generator(
    always_on_prob,
    always_off_prob,
    min_val,
    max_val,
    bits: int = 64,
    allow_unlimited: bool = True,
):
    """Values around `min_val`/`max_val`, plus a rare `2**bits - 1` for the type's maximum.

    Pass `allow_unlimited=False` for a duration: the maximum means "unlimited" for a size or
    a count, but for a delay or a timeout it only hangs whatever waits on it."""

    def gen():
        tmp = random.random()
        if tmp <= always_on_prob:
            return min_val
        if tmp <= always_on_prob + always_off_prob:
            return max_val
        if (
            allow_unlimited
            and tmp <= always_on_prob + always_off_prob + 0.01
            and isinstance(min_val, int)
            and isinstance(max_val, int)
        ):
            return 2**bits - 1

        if isinstance(min_val, int) and isinstance(max_val, int):
            return random.randint(min_val, max_val)
        return random.uniform(min_val, max_val)

    return gen


def file_size_value(max_val: int, bits: int = 64, min_val: int = 1):
    def gen():
        return str(
            threshold_generator(0.2, 0.2, min_val, max_val, bits)()
        ) + random.choice(
            ["Ki", "Ki", "Mi", "Gi"]  # Increased probability
        )

    return gen


true_false_lambda = lambda: random.randint(0, 1)
threads_lambda = lambda: random.randint(0, multiprocessing.cpu_count())
no_zero_threads_lambda = lambda: random.randint(1, multiprocessing.cpu_count())

# How long `dolor.py` waits for a server to stop before force killing it, which fails the run.
# The server's own `shutdown_wait_unfinished` must stay under this, or a drain slower than the
# window is reported as a shutdown failure rather than letting the server give up on its own.
SERVER_STOP_WAIT_SECONDS = 30

# How long `dolor.py` waits for a restarted server to answer before giving up on it.
SERVER_START_WAIT_SECONDS = 180

# A debug build checks every segment of each filesystem cache at startup, 3 minutes for 26k of
# them, so `max_elements` is capped to keep a restart within `SERVER_START_WAIT_SECONDS`.
MAX_CACHE_ELEMENTS = 10000

# A server loads the dropped tables that it has not removed yet before it opens its ports, with about
# 11 GET requests for each part on S3, so a lower limit keeps a healthy server down for longer than
# `SERVER_START_WAIT_SECONDS`. This one allows for about 3000 parts.
MIN_S3_GET_RPS = 200

# The sleeps `dolor.py` takes between stopping and starting a server: one for the process to
# settle before the binary may be swapped, one for the Keeper session to expire.
SERVER_SETTLE_SLEEP_SECONDS = 1
KEEPER_SESSION_EXPIRE_SLEEP_SECONDS = 3

# The ports these services listen on inside the docker network, which is how the server reaches them.
# The cluster's nginx/redis/mongo/kafka ports are host-side (Kafka's listener there advertises localhost).
NGINX_INTERNAL_PORT = 80
REDIS_INTERNAL_PORT = 6379
MONGO_INTERNAL_PORT = 27017
KAFKA_INTERNAL_PORT = 19092
NATS_INTERNAL_PORT = 4444
RABBITMQ_INTERNAL_PORT = 5672
# The broker's default user in `docker_compose_rabbitmq.yml`
RABBITMQ_USER = "root"
RABBITMQ_PASSWORD = "clickhouse"
# The named collection of each broker in the server config, which BuzzHouse may use for the connection
STREAMING_NAMED_COLLECTIONS = {
    "kafka": "dolor_kafka",
    "nats": "dolor_nats",
    "rabbitmq": "dolor_rabbitmq",
}


rocksdb_properties = {
    "rocksdb": {
        "options": {
            "max_background_jobs": threshold_generator(0.2, 0.2, 0, 100),
        }
    }
}

zookeeper_client_properties = {
    "connection_timeout_ms": threshold_generator(
        0.2, 0.2, 100, 10000, allow_unlimited=False
    ),
    # Kept large: a request over the limit fails, and table metadata can be big
    "max_request_size": threshold_generator(
        0.2, 0.2, 1024 * 1024, 100 * 1024 * 1024, allow_unlimited=False
    ),
    "num_connection_retries": lambda: random.randint(1, 5),
    "pass_opentelemetry_tracing_context": true_false_lambda,
    # Fault injection after startup only, `enable_fault_injections_during_startup` stays off
    # "recv_fault_probability": threshold_generator(0.6, 0.0, 0.0, 0.01),
    # "recv_sleep_ms": threshold_generator(0.2, 0.2, 0, 200, allow_unlimited=False),
    # "recv_sleep_probability": threshold_generator(0.6, 0.0, 0.0, 0.05),
    # "send_fault_probability": threshold_generator(0.6, 0.0, 0.0, 0.01),
    # "send_sleep_ms": threshold_generator(0.2, 0.2, 0, 200, allow_unlimited=False),
    # "send_sleep_probability": threshold_generator(0.6, 0.0, 0.0, 0.05),
    "use_compression": true_false_lambda,
    # Not `use_xid_64`: Keeper rejects the handshake of such a client unless its own
    # `coordination_settings.use_xid_64` is on, which is off by default and drawn per Keeper node
    "zookeeper_load_balancing": lambda: random.choice(
        [
            "random",
            "in_order",
            "nearest_hostname",
            "hostname_levenshtein_distance",
            "hostname_longest_common_prefix",
            "hostname_longest_common_suffix",
            "first_or_random",
            "round_robin",
        ]
    ),
}


def add_zookeeper_fallback_session_lifetime(zookeeper_xml: ET.Element):
    """`ZooKeeperArgs` requires both bounds of `fallback_session_lifetime`, so it is not in the dict."""
    if random.randint(1, 100) <= 30 and zookeeper_xml.find("fallback_session_lifetime") is None:
        lifetime_xml = ET.SubElement(zookeeper_xml, "fallback_session_lifetime")
        min_sec = random.randint(0, 600)
        ET.SubElement(lifetime_xml, "min").text = str(min_sec)
        ET.SubElement(lifetime_xml, "max").text = str(min_sec + random.randint(0, 600))


possible_properties = {
    "access_control_improvements": {
        "on_cluster_queries_require_cluster_grant": true_false_lambda,
        "role_cache_expiration_time_seconds": threshold_generator(
            0.2, 0.2, 1, 60, allow_unlimited=False
        ),
        "select_from_information_schema_requires_grant": true_false_lambda,
        "select_from_system_db_requires_grant": true_false_lambda,
        "settings_constraints_replace_previous": true_false_lambda,
        "table_engines_require_grant": true_false_lambda,
        "throw_on_unmatched_row_policies": true_false_lambda,
        "users_without_row_policies_can_read_rows": true_false_lambda,
    },
    "aggregate_function_group_array_action_when_limit_is_reached": lambda: random.choice(
        ["throw", "discard"]
    ),
    "aggregate_function_group_array_max_element_size": threshold_generator(
        0.2, 0.2, 0, 10000
    ),
    "ai_call_result_cache_size": threshold_generator(0.2, 0.2, 0, 104857600),
    "ai_call_result_cache_ttl": threshold_generator(0.2, 0.2, 0, 3600),
    "allow_feature_tier": lambda: random.randint(0, 3),
    "allow_use_jemalloc_memory": true_false_lambda,
    "apply_default_sql_security_to_streaming_tables": true_false_lambda,
    "async_insert_queue_flush_on_shutdown": true_false_lambda,
    "async_insert_threads": threads_lambda,
    "async_load_databases": true_false_lambda,
    "async_load_system_database": true_false_lambda,
    "asynchronous_heavy_metrics_update_period_s": threshold_generator(
        0.2, 0.2, 1, 60, allow_unlimited=False
    ),
    "asynchronous_metrics_enable_heavy_metrics": true_false_lambda,
    "asynchronous_metrics_keeper_metrics_only": true_false_lambda,
    "asynchronous_metrics_key_values_mode": lambda: random.choice(
        ["key_values", "legacy_names", "both"]
    ),
    "asynchronous_metrics_update_period_s": threshold_generator(
        0.2, 0.2, 1, 30, allow_unlimited=False
    ),
    "background_buffer_flush_schedule_pool_size": threads_lambda,
    "background_common_pool_size": no_zero_threads_lambda,
    "background_distributed_schedule_pool_size": no_zero_threads_lambda,
    "background_fetches_pool_size": no_zero_threads_lambda,
    # `background_pool_size * ratio` must be >= 1 or MergeTreeBackgroundExecutor throws
    # INVALID_CONFIG_PARAMETER at startup. The two ranges below keep 4 * 0.25 = 1 as the
    # worst case, so they can stay independent lambdas
    # "background_merges_mutations_concurrency_ratio": threshold_generator(
    #    0.2, 0.2, 0.25, 4.0
    # ),
    "background_merges_mutations_scheduling_policy": lambda: random.choice(
        ["round_robin", "shortest_task_first"]
    ),
    "background_message_broker_schedule_pool_size": no_zero_threads_lambda,
    "background_move_pool_size": no_zero_threads_lambda,
    # "background_pool_size": threshold_generator(0.2, 0.2, 4, 64, 7),
    # Clamped to background_schedule_pool_size internally, so any value is safe
    "background_schedule_pool_initial_size": threshold_generator(0.2, 0.2, 0, 128),
    "background_schedule_pool_max_parallel_tasks_per_type_ratio": threshold_generator(
        0.2, 0.2, 0.0, 1.0
    ),
    "background_schedule_pool_size": no_zero_threads_lambda,
    "background_streaming_schedule_pool_size": no_zero_threads_lambda,
    "backup_threads": no_zero_threads_lambda,
    "backups_io_thread_pool_queue_size": threshold_generator(0.2, 0.2, 0, 1000),
    "bcrypt_workfactor": threshold_generator(0.2, 0.2, 4, 10, 3),
    "cache_size_to_ram_max_ratio": threshold_generator(0.2, 0.2, 0.01, 1.0),
    # "cannot_allocate_thread_fault_injection_probability": threshold_generator(
    #     0.2, 0.2, 0.0, 0.001
    # ),
    "cgroups_memory_usage_observer_wait_time": threshold_generator(
        0.2, 0.2, 0, 60, allow_unlimited=False
    ),
    "collect_connection_metrics": true_false_lambda,
    "columns_cache_free_memory_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "columns_cache_history_window_ms": threshold_generator(0.2, 0.2, 0, 10000),
    "columns_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "columns_cache_size": threshold_generator(0.2, 0.2, 0, 2 * 1024 * 1024 * 1024),
    "columns_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "columns_cache_size_to_ram_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "compiled_expression_cache_elements_size": threshold_generator(0.2, 0.2, 0, 10000),
    # In bytes (default 128Mi), unlike the element count above
    "compiled_expression_cache_size": threshold_generator(
        0.2, 0.2, 0, 512 * 1024 * 1024, 31
    ),
    "concurrent_threads_lazy_allocation": true_false_lambda,
    "concurrent_threads_scheduler": lambda: random.choice(
        ["round_robin", "fair_round_robin", "max_min_fair"]
    ),
    "concurrent_threads_soft_limit_num": threads_lambda,
    "concurrent_threads_soft_limit_ratio_to_cores": threads_lambda,
    "config_reload_interval_ms": threshold_generator(
        0.2, 0.2, 500, 10000, allow_unlimited=False
    ),
    "cpu_slot_parking": true_false_lambda,
    "cpu_slot_preemption_timeout_ms": threshold_generator(
        0.2, 0.2, 0, 5000, allow_unlimited=False
    ),
    "cpu_slot_quantum_ns": threshold_generator(
        0.2, 0.2, 0, 100000000, allow_unlimited=False
    ),
    "create_table_as_table_function_with_engine": true_false_lambda,
    "database_atomic_delay_before_drop_table_sec": threshold_generator(
        0.2, 0.2, 0, 60, allow_unlimited=False
    ),
    "database_catalog_drop_error_cooldown_sec": threshold_generator(
        0.2, 0.2, 0, 30, allow_unlimited=False
    ),
    "database_catalog_drop_table_concurrency": threads_lambda,
    "database_catalog_shutdown_table_concurrency": threads_lambda,
    "database_replicated_allow_detach_permanently": true_false_lambda,
    "database_replicated_drop_broken_tables": true_false_lambda,
    "dictionaries_external_source_queries_select_only": true_false_lambda,
    "dictionaries_lazy_load": true_false_lambda,
    "dictionary_background_reconnect_interval": threshold_generator(
        0.2, 0.2, 100, 10000, allow_unlimited=False
    ),
    "disable_insertion_and_mutation": true_false_lambda,
    "disable_internal_dns_cache": true_false_lambda,
    "disk_connections_hard_limit": threshold_generator(0.2, 0.2, 0, 400000),
    "disk_connections_rcvbuf": threshold_generator(0.2, 0.2, 0, 16 * 1024 * 1024),
    "disk_connections_sndbuf": threshold_generator(0.2, 0.2, 0, 16 * 1024 * 1024),
    "disk_connections_soft_limit": threshold_generator(0.2, 0.2, 0, 10000),
    "disk_connections_store_limit": threshold_generator(0.2, 0.2, 0, 20000),
    "disk_connections_warn_limit": threshold_generator(0.2, 0.2, 0, 15000),
    "display_secrets_in_show_and_select": true_false_lambda,
    "distributed_cache_apply_throttling_settings_from_client": true_false_lambda,
    "distributed_cache_keep_up_free_connections_ratio": threshold_generator(
        0.2, 0.2, 0.0, 1.0
    ),
    # The other `distributed_ddl_*` server settings are read only under `distributed_ddl`, see
    # `DistributedDDLPropertiesGroup`: at the root the unknown-element check rejects them.
    "distributed_ddl_use_initial_user_and_roles": true_false_lambda,
    # Few files and threads, so that queries often remove their temporary files themselves
    "distributed_query_temporary_files_remover_max_pending_files": threshold_generator(
        0.2, 0.2, 0, 1000
    ),
    "distributed_query_temporary_files_remover_threads": threshold_generator(
        0.2, 0.2, 0, 8, 4
    ),
    "dns_allow_resolve_names_to_ipv4": true_false_lambda,
    "dns_allow_resolve_names_to_ipv6": true_false_lambda,
    "dns_cache_max_entries": threshold_generator(0.2, 0.2, 0, 1024),
    "dns_cache_update_period": threshold_generator(
        0.2, 0.2, 1, 600, allow_unlimited=False
    ),
    "dns_max_consecutive_failures": threshold_generator(0.2, 0.2, 1, 10, 4),
    "drop_distributed_cache_pool_size": threads_lambda,
    "drop_distributed_cache_queue_size": threshold_generator(0.2, 0.2, 0, 1000),
    "enable_azure_sdk_logging": true_false_lambda,
    "enable_system_unfreeze": true_false_lambda,
    "enable_webterminal": true_false_lambda,
    "encryption_header_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "encryption_header_cache_size": threshold_generator(0.2, 0.2, 0, 104857600),
    "encryption_header_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "format_parsing_thread_pool_queue_size": threshold_generator(0.2, 0.2, 0, 1000),
    "format_schema_cache_max_entries": threshold_generator(0.2, 0.2, 0, 1024),
    "global_profiler_cpu_time_period_ns": threshold_generator(
        0.2, 0.2, 0, 1000000000, allow_unlimited=False
    ),
    "global_profiler_real_time_period_ns": threshold_generator(
        0.2, 0.2, 0, 1000000000, allow_unlimited=False
    ),
    "handshake_timeout_milliseconds": threshold_generator(
        0.2, 0.2, 1000, 30000, allow_unlimited=False
    ),
    "http_allow_path_requests": true_false_lambda,
    "http_connections_hard_limit": threshold_generator(0.2, 0.2, 0, 400000),
    "http_connections_rcvbuf": threshold_generator(0.2, 0.2, 0, 16 * 1024 * 1024),
    "http_connections_sndbuf": threshold_generator(0.2, 0.2, 0, 16 * 1024 * 1024),
    "http_connections_soft_limit": threshold_generator(0.2, 0.2, 0, 10000),
    "http_connections_store_limit": threshold_generator(0.2, 0.2, 0, 20000),
    "http_connections_warn_limit": threshold_generator(0.2, 0.2, 0, 15000),
    # Not 0: idle connections would then hold the shutdown for the whole keep-alive timeout
    "http_shutdown_poll_interval": threshold_generator(
        0.2, 0.2, 1, 5, allow_unlimited=False
    ),
    "iceberg_background_schedule_pool_size": threads_lambda,
    "iceberg_catalog_threadpool_pool_size": threads_lambda,
    "iceberg_catalog_threadpool_queue_size": threshold_generator(0.2, 0.2, 0, 1000),
    "iceberg_compaction_threadpool_pool_size": threads_lambda,
    "iceberg_compaction_threadpool_queue_size": threshold_generator(0.2, 0.2, 0, 1000),
    "iceberg_metadata_files_cache_max_entries": threshold_generator(0.2, 0.2, 0, 1024),
    "iceberg_metadata_files_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "iceberg_metadata_files_cache_size": threshold_generator(0.2, 0.2, 0, 5368709120),
    "iceberg_metadata_files_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "iceberg_scheduler_compaction_threadpool_pool_size": threads_lambda,
    "iceberg_scheduler_compaction_threadpool_queue_size": threshold_generator(
        0.2, 0.2, 0, 1000
    ),
    "ignore_empty_sql_security_in_create_view_query": true_false_lambda,
    "implicit_default_workload": true_false_lambda,
    "index_analysis_thread_pool_queue_size": threshold_generator(0.2, 0.2, 0, 1000),
    "index_mark_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "index_mark_cache_prewarm_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "index_mark_cache_size": threshold_generator(0.2, 0.2, 0, 5368709120),
    "index_mark_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "index_uncompressed_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "index_uncompressed_cache_size": threshold_generator(0.2, 0.2, 0, 5368709120),
    "index_uncompressed_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "interserver_tables_status_require_auth": true_false_lambda,
    "io_thread_pool_queue_size": threshold_generator(0.2, 0.2, 0, 1000),
    "jemalloc_collect_global_profile_samples_in_trace_log": true_false_lambda,
    "jemalloc_enable_background_threads": true_false_lambda,
    "jemalloc_enable_global_profiler": true_false_lambda,
    "jemalloc_flush_profile_interval_bytes": threshold_generator(
        0.2, 0.2, 0, 100 * 1024 * 1024
    ),
    "jemalloc_flush_profile_on_memory_exceeded": true_false_lambda,
    "jemalloc_flush_profile_on_memory_exceeded_interval": threshold_generator(
        0.2, 0.2, 0, 10000, allow_unlimited=False
    ),
    # Above 4 (measured on a 32-core host) jemalloc keeps its own value, and the server's check that
    # the setting was applied fails a `chassert` at startup, killing debug builds
    "jemalloc_max_background_threads_num": lambda: random.choice([0, 1, 2, 4]),
    "jemalloc_merge_tree_arenas": threshold_generator(0.2, 0.2, 1, 8, 4),
    # log2 of the sampling interval in bytes (default 19 = 512KiB); keep a floor
    # so the profiler doesn't sample nearly every allocation
    "jemalloc_profiler_sampling_rate": threshold_generator(0.2, 0.2, 10, 32),
    "keep_alive_timeout": threshold_generator(0.2, 0.2, 1, 60, allow_unlimited=False),
    "keeper_multiread_batch_size": threshold_generator(0.2, 0.2, 1, 1000),
    # `keeper_server_socket_*_timeout_sec` are read as `keeper_server.socket_*_timeout_sec`,
    # so they are in `keeper_settings`.
    "load_marks_threadpool_pool_size": threads_lambda,
    "load_marks_threadpool_queue_size": threshold_generator(0.2, 0.2, 0, 1000),
    # DiskLocal reads this at the config root, not under the disk
    "local_disk_check_period_ms": threshold_generator(
        0.2, 0.2, 0, 60000, allow_unlimited=False
    ),
    "logger": {
        # Not lower: the health check looks for errors in `text_log`, and a cut message can lose them
        "max_message_size": threshold_generator(0.2, 0.2, 64 * 1024, 4 * 1024 * 1024),
    },
    "mark_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "mark_cache_prewarm_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "mark_cache_size": threshold_generator(0.2, 0.2, 0, 5368709120),
    "mark_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "max_active_parts_loading_thread_pool_size": threads_lambda,
    "max_authentication_methods_per_user": threshold_generator(0.2, 0.2, 1, 100, 7),
    "max_backup_bandwidth_for_server": threshold_generator(0.2, 0.2, 0, 100000),
    "max_backups_io_thread_pool_free_size": threshold_generator(0.2, 0.2, 0, 1000),
    "max_backups_io_thread_pool_size": threads_lambda,
    "max_build_vector_similarity_index_thread_pool_size": threads_lambda,
    "max_cache_dictionary_update_thread_pool_size": no_zero_threads_lambda,
    "max_concurrent_insert_queries": threshold_generator(0.2, 0.2, 0, 50),
    "max_concurrent_queries": threshold_generator(0.2, 0.2, 0, 100),
    "max_concurrent_select_queries": threshold_generator(0.2, 0.2, 0, 50),
    "max_connections": threshold_generator(0.2, 0.2, 100, 4096, 31),
    "max_database_num_to_throw": threshold_generator(0.2, 0.2, 0, 10),
    "max_database_num_to_warn": threshold_generator(0.2, 0.2, 1, 10, 4),
    "max_database_replicated_create_table_thread_pool_size": threads_lambda,
    "max_dictionary_num_to_throw": threshold_generator(0.2, 0.2, 0, 10),
    "max_dictionary_num_to_warn": threshold_generator(0.2, 0.2, 1, 10, 4),
    "max_distributed_cache_read_bandwidth_for_server": threshold_generator(
        0.2, 0.2, 0, 100000
    ),
    "max_distributed_cache_write_bandwidth_for_server": threshold_generator(
        0.2, 0.2, 0, 100000
    ),
    "max_entries_for_hash_table_stats": threshold_generator(0.2, 0.2, 0, 10000),
    "max_fetch_partition_thread_pool_size": threads_lambda,
    "max_format_parsing_thread_pool_free_size": threshold_generator(0.2, 0.2, 0, 1000),
    "max_format_parsing_thread_pool_size": threads_lambda,
    "max_held_snapshots": threshold_generator(0.2, 0.2, 0, 10),
    "max_http_index_page_size": threshold_generator(0.2, 0.2, 0, 10 * 1024 * 1024),
    "max_index_analysis_thread_pool_free_size": threshold_generator(0.2, 0.2, 0, 1000),
    "max_index_analysis_thread_pool_size": threads_lambda,
    "max_io_thread_pool_free_size": threshold_generator(0.2, 0.2, 0, 1000),
    "max_io_thread_pool_size": threads_lambda,
    "max_local_read_bandwidth_for_server": threshold_generator(0.2, 0.2, 0, 100000),
    "max_local_write_bandwidth_for_server": threshold_generator(0.2, 0.2, 0, 100000),
    "max_materialized_views_count_for_table": threshold_generator(0.2, 0.2, 0, 8),
    "max_merges_bandwidth_for_server": threshold_generator(0.2, 0.2, 0, 100000),
    "max_mutations_bandwidth_for_server": threshold_generator(0.2, 0.2, 0, 100000),
    "max_named_collection_num_to_throw": threshold_generator(0.2, 0.2, 0, 1000),
    "max_named_collection_num_to_warn": threshold_generator(0.2, 0.2, 1, 1000, 10),
    "max_open_files": threshold_generator(0.2, 0.2, 0, 100),
    "max_outdated_parts_loading_thread_pool_size": threads_lambda,
    "max_part_num_to_warn": threshold_generator(0.2, 0.2, 1, 10000, 14),
    # In bytes, 0 is unlimited. A low value makes every DROP PARTITION of a real partition
    # fail, which is worth hitting but not on most runs
    "max_partition_size_to_drop": lambda: random.choice(
        [0, 0, 0, 0, 1024 * 1024, 50 * 1024 * 1024 * 1024]
    ),
    "max_parts_cleaning_thread_pool_size": threads_lambda,
    "max_pending_mutations_execution_time_to_warn": threshold_generator(
        0.2, 0.2, 1, 86400, 17
    ),
    "max_pending_mutations_to_warn": threshold_generator(0.2, 0.2, 1, 500, 9),
    "max_per_cpu_untracked_memory": threshold_generator(0.2, 0.2, 0, 8 * 1024 * 1024),
    "max_prefixes_deserialization_thread_pool_free_size": threshold_generator(
        0.2, 0.2, 0, 1000
    ),
    "max_prefixes_deserialization_thread_pool_size": no_zero_threads_lambda,
    # 0 disables ReaderExecutor connection reuse
    "max_remote_read_connections": threshold_generator(0.2, 0.2, 0, 1000),
    "max_remote_read_network_bandwidth_for_server": threshold_generator(
        0.2, 0.2, 0, 1000
    ),
    "max_remote_write_network_bandwidth_for_server": threshold_generator(
        0.2, 0.2, 0, 1000
    ),
    "max_replicated_fetches_network_bandwidth_for_server": threshold_generator(
        0.2, 0.2, 0, 1000
    ),
    "max_replicated_sends_network_bandwidth_for_server": threshold_generator(
        0.2, 0.2, 0, 1000
    ),
    "max_replicated_table_num_to_throw": threshold_generator(0.2, 0.2, 0, 10),
    "max_replicated_table_num_to_warn": threshold_generator(0.2, 0.2, 1, 10, 4),
    # "max_server_memory_usage": threshold_generator(0.2, 0.2, 0, 10),
    # Not lower than a quarter: below that the server spends the whole run answering
    # MEMORY_LIMIT_EXCEEDED. 0 is left out on purpose, it only means "unlimited"
    "max_server_memory_usage_to_ram_ratio": threshold_generator(0.2, 0.2, 0.25, 1.0),
    "max_shared_merge_tree_cache_hints_thread_pool_size": threads_lambda,
    "max_snapshot_commit_thread_pool_free_size": threshold_generator(0.2, 0.2, 0, 1000),
    "max_snapshot_commit_thread_pool_size": threads_lambda,
    "max_table_num_to_throw": threshold_generator(0.2, 0.2, 0, 10),
    "max_table_num_to_warn": threshold_generator(0.2, 0.2, 1, 10, 4),
    # In bytes, 0 is unlimited, same reasoning as max_partition_size_to_drop
    "max_table_size_to_drop": lambda: random.choice(
        [0, 0, 0, 0, 1024 * 1024, 50 * 1024 * 1024 * 1024]
    ),
    # "max_temporary_data_on_disk_size": threshold_generator(0.2, 0.2, 0, 1000), not worth to mess around
    # What does not fit is spilled to the disk of the part, so low limits are safe
    "max_temporary_data_on_disk_ratio_for_serialization_spills": threshold_generator(
        0.2, 0.2, 0.0, 1.0
    ),
    "max_temporary_data_on_disk_size_for_serialization_spills": threshold_generator(
        0.2, 0.2, 0, 10 * 1024 * 1024
    ),
    "max_thread_pool_free_size": threshold_generator(0.2, 0.2, 0, 1000),
    "max_thread_pool_size": threshold_generator(0.2, 0.2, 700, 10000),
    "max_unexpected_parts_loading_thread_pool_size": threads_lambda,
    "max_view_num_to_throw": threshold_generator(0.2, 0.2, 0, 10),
    "max_view_num_to_warn": threshold_generator(0.2, 0.2, 1, 10, 4),
    "max_waiting_queries": threshold_generator(0.2, 0.2, 0, 100),
    "max_zookeeper_pooled_connections": threshold_generator(0.2, 0.2, 0, 100, 7),
    "memory_worker_correct_memory_tracker": true_false_lambda,
    "memory_worker_decay_adjustment_period_ms": threshold_generator(
        0.2, 0.2, 0, 30000, allow_unlimited=False
    ),
    "memory_worker_dynamic_hard_limit": true_false_lambda,
    "memory_worker_period_ms": threshold_generator(
        0.2, 0.2, 0, 10000, allow_unlimited=False
    ),
    "memory_worker_purge_dirty_pages_threshold_ratio": threshold_generator(
        0.2, 0.2, 0.0, 1.0
    ),
    "memory_worker_purge_total_memory_threshold_ratio": threshold_generator(
        0.2, 0.2, 0.0, 1.0
    ),
    "memory_worker_rss_speculative_reserve_ratio": threshold_generator(
        0.2, 0.2, 0.0, 1.0
    ),
    "memory_worker_use_cgroup": true_false_lambda,
    # In bytes, 0 is unlimited. Under a few hundred Mi no background merge or mutation is
    # ever scheduled, so the range has to be at RAM scale and not a plain count
    "merges_mutations_memory_usage_soft_limit": threshold_generator(
        0.2, 0.2, 0, 8 * 1024 * 1024 * 1024, 31
    ),
    "merges_mutations_memory_usage_to_ram_ratio": threshold_generator(
        0.2, 0.2, 0.0, 1.0
    ),
    "message_queue_disable_insertion": true_false_lambda,
    # Small values log a stack trace on almost every allocation
    "min_allocation_size_to_log_stack_trace": lambda: random.choice(
        [0, 1024 * 1024, 64 * 1024 * 1024, 1024 * 1024 * 1024]
    ),
    "min_allocation_size_to_throw_on_memory_limit": threshold_generator(
        0.2, 0.2, 0, 1024 * 1024
    ),
    "mlock_executable": true_false_lambda,
    "mlock_executable_min_total_memory_amount_bytes": threshold_generator(
        0.2, 0.2, 0, 10 * 1024 * 1024
    ),
    "mmap_cache_size": threshold_generator(0.2, 0.2, 0, 2000),
    "oom_canary_enable": true_false_lambda,
    # The `OOMCanary` constructor rejects an initial backoff above the maximum one, so this
    # range ends where the one below starts instead of the two being drawn independently.
    "oom_canary_initial_backoff_seconds": threshold_generator(
        0.2, 0.2, 0, 10, allow_unlimited=False
    ),
    "oom_canary_max_backoff_seconds": threshold_generator(
        0.2, 0.2, 10, 120, allow_unlimited=False
    ),
    "oom_canary_max_rapid_relaunches": threshold_generator(0.2, 0.2, 0, 100),
    "oom_canary_relaunch": true_false_lambda,
    # bits=27 keeps the occasional "huge value" case at 128Mi instead of 2^64
    "oom_canary_size": threshold_generator(0.2, 0.2, 0, 104857600, 27),
    "os_collect_psi_metrics": true_false_lambda,
    "os_threads_nice_value_distributed_cache_tcp_handler": threshold_generator(
        0.2, 0.2, -20, 19, 4
    ),
    "os_threads_nice_value_merge_mutate": threshold_generator(0.2, 0.2, -20, 19, 4),
    "os_threads_nice_value_zookeeper_client_send_receive": threshold_generator(
        0.2, 0.2, -20, 19, 4
    ),
    "page_cache_free_memory_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "page_cache_history_window_ms": threshold_generator(
        0.2, 0.2, 0, 1000, allow_unlimited=False
    ),
    # `Server.cpp` refuses to start when the minimum exceeds a non-zero maximum, so the two
    # ranges are ordered rather than drawn independently from the same one. The minimum also
    # gives up the unlimited draw, which would clear any maximum; on a floor it means nothing.
    "page_cache_max_size": threshold_generator(0.2, 0.2, 1048576, 2097152),
    "page_cache_min_size": threshold_generator(
        0.2, 0.2, 0, 1048576, allow_unlimited=False
    ),
    "page_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "page_cache_shards": threshold_generator(0.2, 0.2, 0, 10, allow_unlimited=False),
    "page_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "paimon_metadata_files_cache_max_entries": threshold_generator(0.2, 0.2, 0, 1024),
    "paimon_metadata_files_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "paimon_metadata_files_cache_size": threshold_generator(0.2, 0.2, 0, 5368709120),
    "paimon_metadata_files_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "parquet_metadata_cache_max_entries": threshold_generator(0.2, 0.2, 0, 1024),
    "parquet_metadata_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "parquet_metadata_cache_size": threshold_generator(0.2, 0.2, 0, 5368709120),
    "parquet_metadata_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "parts_kill_delay_period": threshold_generator(
        0.2, 0.2, 0, 60, allow_unlimited=False
    ),
    "parts_kill_delay_period_random_add": threshold_generator(
        0.2, 0.2, 0, 100, allow_unlimited=False
    ),
    "parts_killer_max_condemned_parts_per_batch": threshold_generator(
        0.2, 0.2, 1, 100000
    ),  # Cloud setting
    "parts_killer_pool_size": threads_lambda,  # Cloud setting
    "per_cpu_untracked_memory_thread_buffer": threshold_generator(
        0.2, 0.2, 0, 1024 * 1024
    ),
    "point_in_polygon_cache_size": threshold_generator(0.2, 0.2, 0, 104857600),
    "prefetch_threadpool_pool_size": threshold_generator(0.2, 0.2, 1, 1000),
    "prefetch_threadpool_queue_size": threshold_generator(0.2, 0.2, 0, 1000),
    "prefixes_deserialization_thread_pool_thread_pool_queue_size": threshold_generator(
        0.2, 0.2, 0, 1000
    ),
    "prepare_system_log_tables_on_startup": true_false_lambda,
    "primary_index_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "primary_index_cache_prewarm_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "primary_index_cache_size": threshold_generator(0.2, 0.2, 0, 5368709120),
    "primary_index_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "process_query_plan_packet": true_false_lambda,
    # `prometheus_keeper_metrics_only` is read only as `prometheus.keeper_metrics_only`
    "public_macros": lambda: ",".join(
        random.sample(["cluster", "instance", "replica", "shard"], random.randint(0, 4))
    ),
    "query_cache": {
        "max_entries": threshold_generator(0.2, 0.2, 0, 1024),
        "max_entry_size_in_bytes": threshold_generator(0.2, 0.2, 0, 10 * 1024 * 1024),
        "max_entry_size_in_rows": threshold_generator(0.2, 0.2, 0, 10000),
        "max_size_in_bytes": threshold_generator(0.2, 0.2, 0, 10 * 1024 * 1024),
    },
    # The `query_cache_*` server settings are read only under `query_cache` above
    "query_condition_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "query_condition_cache_size": threshold_generator(0.2, 0.2, 0, 104857600),
    "query_condition_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "query_slot_admission_uses_priority": true_false_lambda,
    # In [1, 100]; `modify_server_settings` orders them elevated <= high <= critical
    "reader_executor_memory_pressure_critical_level_pct": lambda: random.randint(1, 100),
    "reader_executor_memory_pressure_elevated_level_pct": lambda: random.randint(1, 100),
    "reader_executor_memory_pressure_high_level_pct": lambda: random.randint(1, 100),
    "remap_executable": true_false_lambda,
    # 0 falls back to the generic HTTP timeouts; small values exercise the fetch retries
    "replicated_fetches_http_connection_timeout": threshold_generator(
        0.2, 0.2, 0, 30, allow_unlimited=False
    ),
    "replicated_fetches_http_receive_timeout": threshold_generator(
        0.2, 0.2, 0, 30, allow_unlimited=False
    ),
    "replicated_fetches_http_send_timeout": threshold_generator(
        0.2, 0.2, 0, 30, allow_unlimited=False
    ),
    "restore_threads": no_zero_threads_lambda,
    "s3_allow_server_credentials_for_system_table_disks": true_false_lambda,
    "s3_credentials_provider_max_cache_size": threshold_generator(
        0.2, 0.2, 0, 104857600
    ),
    "s3_load_table_anonymously_if_credentials_restricted": true_false_lambda,
    "s3_max_redirects": threshold_generator(0.2, 0.2, 0, 20, 5),
    "s3_retry_attempts": threshold_generator(0.2, 0.2, 1, 20, 5),
    "s3queue_disable_streaming": true_false_lambda,
    "show_addresses_in_stack_traces": true_false_lambda,
    "show_license_expiration_warnings": true_false_lambda,  # Cloud setting
    # Not randomized: with 1 (the default) the server waits for running backups and restores
    # on shutdown without any time limit, by design, so any long backup would be reported as
    # a shutdown failure. It is always set to 0 below.
    "shutdown_wait_backups_and_restores": lambda: 0,
    # A shutdown can spend `shutdown_wait_unfinished` twice: once cancelling backups and
    # restores, and once more waiting for the connections that ran them to finish.
    "shutdown_wait_unfinished": threshold_generator(
        0.2, 0.2, 0, (SERVER_STOP_WAIT_SECONDS - 10) // 2, allow_unlimited=False
    ),
    "shutdown_wait_unfinished_queries": true_false_lambda,
    "skip_check_for_incorrect_settings": true_false_lambda,
    "snapshot_cleaner_period": threshold_generator(
        0.2, 0.2, 0, 600, allow_unlimited=False
    ),
    "snapshot_cleaner_pool_size": threads_lambda,
    # `StorageMaterializedView::startup` sleeps this long for roughly every second view, so the
    # cost is multiplied by how many the generator has created, against the few seconds
    # `dolor.py` gives a server to come up. Hence far smaller than the setting itself allows.
    "startup_mv_delay_ms": threshold_generator(0.2, 0.2, 0, 10, allow_unlimited=False),
    "statistics_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "statistics_cache_prewarm_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "statistics_cache_size": threshold_generator(0.2, 0.2, 0, 1024 * 1024 * 1024),
    "statistics_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "storage_connections_hard_limit": threshold_generator(0.2, 0.2, 0, 400000),
    "storage_connections_rcvbuf": threshold_generator(0.2, 0.2, 0, 16 * 1024 * 1024),
    "storage_connections_sndbuf": threshold_generator(0.2, 0.2, 0, 16 * 1024 * 1024),
    "storage_connections_soft_limit": threshold_generator(0.2, 0.2, 0, 10000),
    "storage_connections_store_limit": threshold_generator(0.2, 0.2, 0, 20000),
    "storage_connections_warn_limit": threshold_generator(0.2, 0.2, 0, 15000),
    "storage_metadata_write_full_object_key": true_false_lambda,
    "storage_shared_set_join_use_inner_uuid": true_false_lambda,
    "tables_loader_background_pool_size": threads_lambda,
    "tables_loader_foreground_pool_size": threads_lambda,
    "tcp_with_proxy_allow_interserver_mode": true_false_lambda,
    # `temporary_data_in_distributed_cache` needs a distributed cache client, so only
    # `generate_distributed_cache_config` sets it
    "text_index_header_cache_max_entries": threshold_generator(0.2, 0.2, 0, 1024),
    "text_index_header_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "text_index_header_cache_size": threshold_generator(0.2, 0.2, 0, 104857600),
    "text_index_header_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "text_index_postings_cache_max_entries": threshold_generator(0.2, 0.2, 0, 1024),
    "text_index_postings_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "text_index_postings_cache_size": threshold_generator(0.2, 0.2, 0, 104857600),
    "text_index_postings_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "text_index_tokens_cache_max_entries": threshold_generator(0.2, 0.2, 0, 1024),
    "text_index_tokens_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "text_index_tokens_cache_size": threshold_generator(0.2, 0.2, 0, 104857600),
    "text_index_tokens_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "thread_pool_queue_size": threshold_generator(0.2, 0.2, 0, 1000),
    # Both pool sizes are declared `NonZeroUInt64`, which rejects the 0 `threads_lambda` draws.
    "threadpool_local_fs_reader_pool_size": no_zero_threads_lambda,
    "threadpool_local_fs_reader_queue_size": threshold_generator(0.2, 0.2, 0, 20000),
    "threadpool_remote_fs_reader_pool_size": no_zero_threads_lambda,
    "threadpool_remote_fs_reader_queue_size": threshold_generator(0.2, 0.2, 0, 20000),
    "threadpool_writer_pool_size": threshold_generator(0.2, 0.2, 1, 200),
    "threadpool_writer_queue_size": threshold_generator(0.2, 0.2, 0, 1000),
    "throw_on_unknown_workload": true_false_lambda,
    "total_memory_profiler_sample_max_allocation_size": threshold_generator(
        0.2, 0.2, 0, 1024 * 1024
    ),
    "total_memory_profiler_sample_min_allocation_size": threshold_generator(
        0.2, 0.2, 0, 1024 * 1024
    ),
    "total_memory_profiler_step": threshold_generator(0.2, 0.2, 0, 4 * 1024 * 1024),
    # Capped: near 1.0, paired with a small total_memory_profiler_step, this writes a
    # stack trace per allocation and the server crawls
    "total_memory_tracker_sample_probability": threshold_generator(0.2, 0.2, 0.0, 0.01),
    "transaction_log": {
        "fault_probability_after_commit": threshold_generator(0.2, 0.2, 0.0, 1.0),
        "fault_probability_before_commit": threshold_generator(0.2, 0.2, 0.0, 1.0),
    },
    "uncompressed_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "uncompressed_cache_size": threshold_generator(0.2, 0.2, 0, 2097152),
    "uncompressed_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "unique_key_sst_reader_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "unique_key_sst_reader_cache_size_bytes": threshold_generator(0.2, 0.2, 0, 1073741824),
    "unique_key_sst_reader_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "unique_key_bitmap_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "unique_key_bitmap_cache_size_bytes": threshold_generator(0.2, 0.2, 0, 5368709120),
    "unique_key_bitmap_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "unique_key_index_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "unique_key_index_cache_size_bytes": threshold_generator(0.2, 0.2, 0, 5368709120),
    "unique_key_index_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "use_separate_cache_arena": true_false_lambda,
    "use_shared_merge_tree_log_pipeline": true_false_lambda,  # Cloud setting
    "user_profile_events_per_cpu": true_false_lambda,
    "vector_similarity_index_cache_max_entries": threshold_generator(0.2, 0.2, 0, 1024),
    "vector_similarity_index_cache_policy": lambda: random.choice(["LRU", "SLRU", "SIEVE"]),
    "vector_similarity_index_cache_prewarm_ratio": threshold_generator(
        0.2, 0.2, 0.0, 1.0
    ),
    "vector_similarity_index_cache_size": threshold_generator(0.2, 0.2, 0, 5368709120),
    "vector_similarity_index_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "vortex_metadata_cache_max_entries": threshold_generator(0.2, 0.2, 0, 1024),
    "vortex_metadata_cache_size": threshold_generator(0.2, 0.2, 0, 5368709120),
    "wait_dictionaries_load_at_startup": true_false_lambda,
    "workloads_respect_server_cpu_limit": true_false_lambda,
    "workloads_respect_server_memory_limit": true_false_lambda,
    # Used with `workloads_respect_server_memory_limit`
    "workloads_server_memory_to_spill_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "zookeeper": zookeeper_client_properties,
    **rocksdb_properties,
}

distributed_properties = {
    "cleanup_delay_period": threshold_generator(0.2, 0.2, 0, 60, allow_unlimited=False),
    "max_tasks_in_queue": threshold_generator(0.2, 0.2, 0, 1000, allow_unlimited=False),
    "pool_size": no_zero_threads_lambda,
    "task_max_lifetime": threshold_generator(0.2, 0.2, 0, 60, allow_unlimited=False),
}

# Read only by the `plain_rewritable` metadata storage, see `metadata_type_properties`
plain_rewritable_properties = {
    "enable_hard_links": true_false_lambda,
    "metadata_snapshot_enabled": true_false_lambda,
    "metadata_snapshot_write_delay_ms": threshold_generator(0.2, 0.2, 0, 10000),
}

object_storages_properties = {
    "local": {**plain_rewritable_properties},
    "s3": {
        **plain_rewritable_properties,
        # Opts the disk out of the distributed cache of the private binary
        "enable_distributed_cache": true_false_lambda,
        # SeaweedFS rejects a ListObjectsV2 `max-keys` above 65535 with `InvalidArgument`
        "list_object_keys_size": threshold_generator(0.2, 0.2, 1, 65535, 16),
        "metadata_keep_free_space_bytes": threshold_generator(
            0.2, 0.2, 0, 10 * 1024 * 1024
        ),
        "object_metadata_cache_size": threshold_generator(
            0.2, 0.2, 0, 10 * 1024 * 1024
        ),
        # SeaweedFS rejects a DeleteObjects of more than 1000 keys with `InvalidArgument`
        "objects_chunk_size_to_delete": threshold_generator(
            0.2, 0.2, 0, 1000, allow_unlimited=False
        ),
        "remove_shared_recursive_file_limit": threshold_generator(0.2, 0.2, 0, 31),
        "s3_allow_multipart_copy": true_false_lambda,
        "s3_allow_native_copy": true_false_lambda,
        "s3_check_objects_after_upload": true_false_lambda,
        "s3_enable_request_logging": true_false_lambda,
        "s3_max_get_burst": threshold_generator(0.2, 0.2, 0, 100),
        "s3_max_get_rps": threshold_generator(0.2, 0.2, MIN_S3_GET_RPS, 1000),
        "s3_max_inflight_parts_for_one_file": threshold_generator(0.2, 0.2, 0, 16),
        # validateUploadSettings rejects 0
        "s3_max_part_number": threshold_generator(0.2, 0.2, 10, 10000, 14),
        "s3_max_put_burst": threshold_generator(0.2, 0.2, 0, 100),
        "s3_max_put_rps": threshold_generator(0.2, 0.2, 0, 100),
        "s3_max_single_operation_copy_size": threshold_generator(
            0.2, 0.2, 0, 5 * 1024 * 1024 * 1024, 32
        ),
        "s3_max_single_part_upload_size": threshold_generator(
            0.2, 0.2, 0, 10 * 1024 * 1024
        ),
        "s3_max_single_read_retries": threshold_generator(0.2, 0.2, 1, 16),
        "s3_max_unexpected_write_error_retries": threshold_generator(0.2, 0.2, 1, 16),
        # bits=32 so the huge branch stays under the 5Gi S3 part limit
        "s3_max_upload_part_size": threshold_generator(
            0.2, 0.2, 16 * 1024 * 1024, 5 * 1024 * 1024 * 1024, 32
        ),
        # Never above the lower bound of s3_max_upload_part_size: validateUploadSettings
        # rejects min > max, and rejects a zero min. Never below the 5 MiB minimum part size
        # of S3 and SeaweedFS either: `CompleteMultipartUpload` of smaller parts fails with
        # `EntityTooSmall`, so no file above `s3_max_single_part_upload_size` can be written,
        # and the retried metadata writes outlast the shutdown wait.
        "s3_min_upload_part_size": threshold_generator(
            0.2, 0.2, 5 * 1024 * 1024, 16 * 1024 * 1024, 24
        ),
        "s3_request_timeout_ms": threshold_generator(
            0.2, 0.2, 1000, 60000, allow_unlimited=False
        ),
        "s3_retry_attempts": threshold_generator(0.2, 0.2, 1, 20, 5),
        "s3_retry_initial_delay_ms": threshold_generator(
            0.2, 0.2, 1, 500, allow_unlimited=False
        ),
        "s3_retry_max_delay_ms": threshold_generator(
            0.2, 0.2, 1000, 10000, allow_unlimited=False
        ),
        "s3_slow_all_threads_after_network_error": true_false_lambda,
        # Never above the lower bound of s3_max_upload_part_size: validateUploadSettings
        # rejects strict > max. Either disabled (0) or at least the 5 MiB minimum part size,
        # see s3_min_upload_part_size
        "s3_strict_upload_part_size": lambda: (
            0
            if random.random() < 0.5
            else random.randint(5 * 1024 * 1024, 16 * 1024 * 1024)
        ),
        "s3_upload_part_size_multiply_factor": threshold_generator(0.2, 0.2, 1, 10, 4),
        "s3_upload_part_size_multiply_parts_count_threshold": threshold_generator(
            0.2, 0.2, 1, 1000, 10
        ),
        # "server_side_encryption_customer_key_base64": true_false_lambda, not working well
        # "skip_access_check": true_false_lambda, may break the startup
        "support_batch_delete": true_false_lambda,
        # A disk copy waits on this pool, with 0 threads it never finishes
        "thread_pool_size": no_zero_threads_lambda,
        "use_insecure_imds_request": true_false_lambda,
    },
    "azure": {
        **plain_rewritable_properties,
        "enable_distributed_cache": true_false_lambda,
        "check_objects_after_upload": true_false_lambda,
        # bits=31 as for S3: the SDK page size is a 32-bit int, so 2**64 - 1 wraps to -1
        "list_object_keys_size": threshold_generator(0.2, 0.2, 1, 10 * 1024 * 1024, 31),
        # Floor 10, as `s3_max_part_number` above: with `max_single_part_upload_size=0` every write
        # is multipart, and a floor of 1 cannot fit even the disk's startup `checkAccess` probe, so
        # the server rejects the disk with INVALID_CONFIG_PARAMETER and never starts.
        "max_blocks_in_multipart_upload": threshold_generator(0.2, 0.2, 10, 100000),
        "max_inflight_parts_for_one_file": threshold_generator(0.2, 0.2, 1, 100),
        "max_single_download_retries": threshold_generator(0.2, 0.2, 1, 16),
        "max_single_part_copy_size": threshold_generator(
            0.2, 0.2, 0, 1024 * 1024 * 1024
        ),
        "max_single_part_upload_size": threshold_generator(
            0.2, 0.2, 0, 10 * 1024 * 1024
        ),
        "max_single_read_retries": threshold_generator(0.2, 0.2, 1, 16),
        "max_tries": threshold_generator(0.2, 0.2, 1, 16),
        "max_unexpected_write_error_retries": threshold_generator(0.2, 0.2, 1, 16),
        "max_upload_part_size": threshold_generator(
            0.2, 0.2, 16 * 1024 * 1024, 5 * 1024 * 1024 * 1024, 33
        ),
        "metadata_keep_free_space_bytes": threshold_generator(
            0.2, 0.2, 0, 10 * 1024 * 1024
        ),
        # Never above the lower bound of max_upload_part_size: validateUploadSettings
        # rejects min > max, and rejects a zero min
        "min_upload_part_size": threshold_generator(0.2, 0.2, 1, 10 * 1024 * 1024, 24),
        # `objects_chunk_size_to_delete` is read only by S3Settings, so it is left out here
        "object_metadata_cache_size": threshold_generator(
            0.2, 0.2, 0, 10 * 1024 * 1024
        ),
        "remove_shared_recursive_file_limit": threshold_generator(0.2, 0.2, 0, 31),
        "retry_initial_backoff_ms": threshold_generator(
            0.2, 0.2, 0, 5000, allow_unlimited=False
        ),
        "retry_max_backoff_ms": threshold_generator(
            0.2, 0.2, 0, 30000, allow_unlimited=False
        ),
        # "skip_access_check": true_false_lambda, may break the startup
        # Never above the lower bound of max_upload_part_size: validateUploadSettings
        # rejects strict > max
        "strict_upload_part_size": threshold_generator(
            0.2, 0.2, 0, 16 * 1024 * 1024, 24
        ),
        "thread_pool_size": no_zero_threads_lambda,
        "upload_part_size_multiply_factor": threshold_generator(0.2, 0.2, 1, 10, 4),
        "upload_part_size_multiply_parts_count_threshold": threshold_generator(
            0.2, 0.2, 1, 1000
        ),
        "use_native_copy": true_false_lambda,
    },
    "web": {},
}

# Object storage elements that only one metadata storage reads: the server rejects them on any other.
metadata_type_properties = {
    "metadata_keep_free_space_bytes": {"local"},
    "object_metadata_cache_size": {"plain"},
    **{name: {"plain_rewritable"} for name in plain_rewritable_properties},
}

s3_with_keeper_properties = {
    "metadata_cache_cleanup_interval": threshold_generator(
        0.2, 0.2, 1, 60, allow_unlimited=False
    ),
    "metadata_cache_enabled": true_false_lambda,
    "metadata_cache_full_directory_lists": true_false_lambda,
}

metadata_cleanup_properties = {
    "deleted_objects_delay_sec": threshold_generator(
        0.2, 0.2, 0, 60, allow_unlimited=False
    ),
    "enabled": lambda: 1 if random.randint(0, 9) < 9 else 0,
    "interval_sec": threshold_generator(0.2, 0.2, 1, 60, allow_unlimited=False),
    "old_transactions_delay_sec": threshold_generator(
        0.2, 0.2, 0, 60, allow_unlimited=False
    ),
}

# Read by the Keeper metadata storage only, next to `metadata_background_cleanup`
keeper_metadata_properties = {
    **s3_with_keeper_properties,
    "blob_manager": {
        "blob_lease_lifetime": threshold_generator(
            0.2, 0.2, 30, 600, allow_unlimited=False
        ),
        "blob_replication_lifetime": threshold_generator(
            0.2, 0.2, 30, 600, allow_unlimited=False
        ),
        "dead_batch_max_blobs": threshold_generator(0.2, 0.2, 1, 10000),
        "enabled": true_false_lambda,
        "max_infly_lock_requests": threshold_generator(0.2, 0.2, 1, 1000),
        "queue_size_estimation_interval_sec": threshold_generator(
            0.2, 0.2, 1, 60, allow_unlimited=False
        ),
        "use_dead_batches": true_false_lambda,
    },
    "remove_metadata_nodes_after_commit": true_false_lambda,
}

# Read by every `DiskObjectStorage` (any object storage and metadata type)
object_storage_disk_properties = {
    # `BlobKillerThread` clamps the counts and the interval to at least 1
    "data_background_cleanup": {
        "blobs_in_task": threshold_generator(0.2, 0.2, 1, 1000),
        "enabled": true_false_lambda,
        "interval_sec": threshold_generator(0.2, 0.2, 1, 60, allow_unlimited=False),
        "max_blobs_in_task": threshold_generator(0.2, 0.2, 1, 10000),
        "max_metadata_request_size": threshold_generator(0.2, 0.2, 1, 10000),
        "max_threads_count": no_zero_threads_lambda,
        "metadata_request_size": threshold_generator(0.2, 0.2, 1, 1000),
        "threads_count": no_zero_threads_lambda,
    },
    # `BlobCopierThread` does not clamp, so no zero interval or thread count
    "data_background_replication": {
        "enabled": true_false_lambda,
        "interval_sec": threshold_generator(0.2, 0.2, 1, 60, allow_unlimited=False),
        "metadata_request_size": threshold_generator(0.2, 0.2, 1, 1000),
        "threads_count": no_zero_threads_lambda,
    },
    "copy_object_thread_pool_size": no_zero_threads_lambda,
}


cache_storage_properties = {
    "allow_dynamic_cache_resize": true_false_lambda,
    "background_download_max_file_segment_size": threshold_generator(
        0.2, 0.2, 0, 10 * 1024 * 1024
    ),
    "background_download_queue_size_limit": threshold_generator(0.2, 0.2, 0, 128),
    "background_download_threads": threads_lambda,
    "boundary_alignment": threshold_generator(0.2, 0.2, 1, 128, bits=7),
    "bypass_cache_threshold": threshold_generator(0.2, 0.2, 0, 1024 * 1024 * 1024),
    "cache_hits_threshold": threshold_generator(0.2, 0.2, 0, 10, 4),
    "cache_on_write_operations": true_false_lambda,
    "check_cache_probability": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "client_weight_persist_interval_sec": threshold_generator(0.2, 0.2, 1, 600),
    "drop_cache_threads": no_zero_threads_lambda,
    "dynamic_resize_lock_wait_ms": threshold_generator(
        0.2, 0.2, 0, 5000, allow_unlimited=False
    ),
    # `FileCacheSettings::validate` rejects more than a day, 0 disables the tracking
    "efficiency_window_sec": threshold_generator(
        0.2, 0.2, 0, 86400, allow_unlimited=False
    ),
    "enable_bypass_cache_with_threshold": true_false_lambda,
    "expose_prometheus_eviction_metrics": true_false_lambda,
    "expose_prometheus_eviction_metrics_per_user": true_false_lambda,
    "idle_client_check_interval_sec": threshold_generator(
        0.2, 0.2, 0, 3600, allow_unlimited=False
    ),
    "idle_client_eviction_threads": no_zero_threads_lambda,
    "idle_client_ttl_sec": threshold_generator(
        0.2, 0.2, 1, 7 * 24 * 60 * 60, allow_unlimited=False
    ),
    "invalidated_entries_cleanup_interval_ms": threshold_generator(
        0.2, 0.2, 1, 60000, allow_unlimited=False
    ),
    "invalidated_entries_cleanup_remove_batch": threshold_generator(0.2, 0.2, 1, 1000),
    "invalidated_entries_cleanup_threshold": threshold_generator(0.2, 0.2, 1, 100000),
    "keep_free_space_elements_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "keep_free_space_eviction_threads": no_zero_threads_lambda,
    "keep_free_space_remove_batch": threshold_generator(0.2, 0.2, 0, 10 * 1024 * 1024),
    "keep_free_space_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "keep_free_space_state_lock_timeout_ms": threshold_generator(
        0.2, 0.2, 0, 5000, allow_unlimited=False
    ),
    "load_metadata_asynchronously": true_false_lambda,
    "load_metadata_threads": no_zero_threads_lambda,
    "max_elements": threshold_generator(
        0.2, 0.2, 1000, MAX_CACHE_ELEMENTS, allow_unlimited=False
    ),
    "max_file_segment_size": threshold_generator(
        0.2, 0.2, 4 * 1024 * 1024, 32 * 1024 * 1024
    ),  # must be >= default boundary_alignment (4Mi)
    "overcommit_eviction_evict_step": threshold_generator(
        0.2, 0.2, 1, 10 * 1024 * 1024
    ),
    # Capped at the file segment size internally, 0 disables reserve-ahead
    "reserve_granularity": threshold_generator(0.2, 0.2, 0, 32 * 1024 * 1024),
    # "max_size_ratio_to_total_space": threshold_generator(0.2, 0.2, 0.0, 1.0), cannot be specified with `max_size` at the same time
    "skip_cache_on_disk_failure": true_false_lambda,
    "slru_size_ratio": threshold_generator(0.2, 0.2, 0.01, 0.99),
    "split_cache_ratio": threshold_generator(0.2, 0.2, 0.01, 0.99),
    # Used with `use_split_cache`
    "system_cache_extensions": lambda: random.choice(
        [".txt,.json,.idx,.cidx,.dat", ".idx", ".mrk2,.idx,.json", ".bin"]
    ),
    "use_real_disk_size": true_false_lambda,
    "use_split_cache": true_false_lambda,
    "write_cache_per_user_id_directory": true_false_lambda,
}


# `VolumeJBOD` and `IVolume` read these per volume. `max_data_part_size_bytes` and
# `max_data_part_size_ratio` cannot be set together, `add_volume_properties` keeps one.
volume_properties = {
    "description": lambda: generate_xml_safe_string(random.randint(1, 1024)),
    "least_used_ttl_ms": threshold_generator(
        0.2, 0.2, 0, 120000, allow_unlimited=False
    ),
    "load_balancing": lambda: random.choice(["round_robin", "least_used"]),
    "max_data_part_size_bytes": threshold_generator(0.2, 0.2, 0, 10 * 1024 * 1024),
    "max_data_part_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "perform_ttl_move_on_insert": true_false_lambda,
    "prefer_not_to_merge": true_false_lambda,
}

# `StoragePolicy` reads only these at the policy level (`backup_metadata_only` needs read-only volumes)
policy_properties = {
    "description": lambda: generate_xml_safe_string(random.randint(1, 1024)),
    "move_factor": threshold_generator(0.2, 0.2, 0.0, 1.0),
}


def add_volume_properties(volume_xml: ET.Element):
    apply_properties_recursively(volume_xml, volume_properties)
    part_size_bytes = volume_xml.find("max_data_part_size_bytes")
    if part_size_bytes is not None and volume_xml.find("max_data_part_size_ratio") is not None:
        volume_xml.remove(part_size_bytes)


all_disks_properties = {
    # "skip_access_check": true_false_lambda, may break the startup
    "thread_pool_size": no_zero_threads_lambda,
}

# The server rejects a disk element that its disk type does not read, so these go only to the
# kinds that read them (`object_storage/<type>` for an object storage disk).
disk_kind_properties = {
    "keep_free_space_bytes": (
        threshold_generator(0.2, 0.2, 0, 10 * 1024 * 1024),
        {"local", "object_storage/local"},
    ),
    # `loadDiskLocalConfig` rejects it together with `keep_free_space_bytes`, `add_single_disk` keeps one
    "keep_free_space_ratio": (threshold_generator(0.2, 0.2, 0.0, 0.5), {"local"}),
    "min_bytes_for_seek": (
        threshold_generator(0.2, 0.2, 0, 10 * 1024 * 1024),
        {"object_storage/azure"},
    ),
    "readonly": (
        lambda: 1 if random.randint(0, 9) < 2 else 0,
        {
            "object_storage/local",
            "object_storage/s3",
            "object_storage/s3_with_keeper",
            "object_storage/azure",
            "s3_with_keeper",
        },
    ),
}


backup_properties = {
    "allow_concurrent_backups": true_false_lambda,
    "allow_concurrent_restores": true_false_lambda,
    "attempts_to_collect_metadata_before_sleep": threshold_generator(
        0.2, 0.2, 1, 10, 4
    ),
    "collect_metadata_timeout": threshold_generator(
        0.2, 0.2, 1000, 600000, allow_unlimited=False
    ),
    "compare_collected_metadata": true_false_lambda,
    "create_table_timeout": threshold_generator(
        0.2, 0.2, 1000, 300000, allow_unlimited=False
    ),
    "data_file_name_prefix_length": threshold_generator(0.2, 0.2, 0, 8, 3),
    "max_attempts_after_bad_version": threshold_generator(0.2, 0.2, 1, 100, 7),
    # Kept above the upper bound of the min sleep below
    "max_sleep_before_next_attempt_to_collect_metadata": threshold_generator(
        0.2, 0.2, 1000, 10000, 14
    ),
    "min_sleep_before_next_attempt_to_collect_metadata": threshold_generator(
        0.2, 0.2, 1, 500, 9
    ),
    "remove_backup_files_after_failure": true_false_lambda,
    "sync_period_ms": threshold_generator(0.2, 0.2, 1000, 60000, allow_unlimited=False),
    "test_inject_sleep": true_false_lambda,
    "test_randomize_order": true_false_lambda,
}


class PropertiesGroup:
    def __init__(self):
        pass

    @abstractmethod
    def apply_properties(
        self,
        top_root: ET.Element,
        property_element: ET.Element,
        args,
        cluster: ClickHouseCluster,
        is_private_binary: bool,
    ):
        pass


Parameter = typing.Callable[[], int | float] | PropertiesGroup


def sample_from_dict(d: dict[str, Parameter], sample: int) -> dict[str, Parameter]:
    items = random.sample(list(d.items()), sample)
    return dict(items)


def apply_properties_recursively(
    next_root: ET.Element, next_properties: dict[str, Parameter], min_values: int = 1
):
    is_modified = False
    selected_props = sample_from_dict(
        next_properties, random.randint(min_values, len(next_properties))
    )
    for setting, next_child in selected_props.items():
        if next_root.find(setting) is None:
            is_modified = True
            new_element = ET.SubElement(next_root, setting)
            if isinstance(next_child, dict):
                apply_properties_recursively(new_element, next_child, min_values)
            elif isinstance(next_child, PropertiesGroup):
                raise Exception("Can't use Properties Group here")
            else:
                new_element.text = str(next_child())
    return is_modified


def remove_element(property_element: ET.Element, elem: str):
    remove_xml = ET.SubElement(property_element, elem, attrib={"remove": "remove"})
    remove_xml.text = ""


def get_cluster_names(remote_servers: typing.Optional[ET.Element]) -> list[str]:
    """Collect the names of the clusters defined in a `remote_servers` element, which may come
    from another configuration file and hold clusters not named `cluster<N>`. The markers
    `remove_element` adds to drop an inherited cluster are skipped."""
    if remote_servers is None:
        return []
    return [c.tag for c in remote_servers if "remove" not in c.attrib]


def get_cache_setting(cache_element: ET.Element, name: str, default: str) -> str:
    element = cache_element.find(name)
    if element is None or element.get("remove") is not None or not element.text:
        return default
    return element.text


def set_cache_setting(cache_element: ET.Element, name: str, value: str):
    element = cache_element.find(name)
    if element is None:
        element = ET.SubElement(cache_element, name)
    element.attrib.pop("remove", None)
    element.text = value


def parse_cache_size(text: str) -> int:
    for suffix, multiplier in (("Ki", 1 << 10), ("Mi", 1 << 20), ("Gi", 1 << 30), ("Ti", 1 << 40)):
        if text.endswith(suffix):
            return int(text[: -len(suffix)]) * multiplier
    return int(text)


def normalize_cache_properties(
    cache_element: ET.Element, forced_policy: typing.Optional[str] = None
):
    """`FileCacheSettings::validate` checks a cache without `cache_policy` with the default SLRU.
    `forced_policy` is what such a cache gets after `validate` (a distributed cache server forces
    `LRU_OVERCOMMIT`), so it only matters for the checks done later."""
    # Also without the random settings: the server's default `max_elements` is 10 million.
    max_elements = int(get_cache_setting(cache_element, "max_elements", "0"))
    if not 0 < max_elements <= MAX_CACHE_ELEMENTS:
        set_cache_setting(cache_element, "max_elements", str(MAX_CACHE_ELEMENTS))
    policy_is_set = get_cache_setting(cache_element, "cache_policy", "") != ""
    runtime_policy = get_cache_setting(
        cache_element, "cache_policy", forced_policy or "SLRU"
    )
    # The `FileCache` constructor rejects split cache with overcommit policies.
    use_split_cache = cache_element.find("use_split_cache")
    if (
        use_split_cache is not None
        and use_split_cache.text == "1"
        and runtime_policy in ("LRU_OVERCOMMIT", "SLRU_OVERCOMMIT")
    ):
        use_split_cache.text = "0"

    # `max_size_ratio_to_total_space` sizes the cache from the disk at startup, unknown here, so
    # SLRU is avoided: a small disk could leave a queue smaller than a file segment.
    if cache_element.find("max_size_ratio_to_total_space") is not None:
        policy = get_cache_setting(cache_element, "cache_policy", "SLRU")
        if policy in ("SLRU", "SLRU_OVERCOMMIT"):
            # An explicit LRU would be rejected where an overcommit policy is forced
            base = policy if policy_is_set or forced_policy is None else forced_policy
            set_cache_setting(cache_element, "cache_policy", base.replace("SLRU", "LRU"))

    # `FileCacheSettings::validate` rejects an SLRU cache whose file segment does not fit
    # each SLRU queue (of both parts with `use_split_cache`), so shrink the file segment.
    if get_cache_setting(cache_element, "cache_policy", "SLRU") in ("SLRU", "SLRU_OVERCOMMIT"):
        # The same rounding as `std::lround` and `std::clamp` in `FileCacheSettings::validate`.
        get_ratio = lambda total, ratio: int(total * min(max(ratio, 0.0), 1.0) + 0.5)
        ratio = float(get_cache_setting(cache_element, "slru_size_ratio", "0.6"))
        use_split_cache = get_cache_setting(cache_element, "use_split_cache", "0") == "1"
        system_ratio = float(get_cache_setting(cache_element, "split_cache_ratio", "0.1"))

        def get_smallest_queue(total: int) -> int:
            parts = [total]
            if use_split_cache:
                parts = [get_ratio(total, 1 - system_ratio), get_ratio(total, system_ratio)]
            return min(min(get_ratio(part, ratio), get_ratio(part, 1 - ratio)) for part in parts)

        # `SLRUFileCachePriority` also rejects a queue without elements.
        max_elements = int(get_cache_setting(cache_element, "max_elements", "0"))
        while get_smallest_queue(max_elements) == 0 and max_elements < MAX_CACHE_ELEMENTS:
            max_elements += 1
        set_cache_setting(cache_element, "max_elements", str(max_elements))

        max_size = parse_cache_size(get_cache_setting(cache_element, "max_size", "0"))
        smallest_queue_size = get_smallest_queue(max_size)

        max_file_segment_size = parse_cache_size(
            get_cache_setting(cache_element, "max_file_segment_size", str(32 << 20))
        )
        if 0 < smallest_queue_size < max_file_segment_size:
            set_cache_setting(cache_element, "max_file_segment_size", str(smallest_queue_size))
            boundary_alignment = parse_cache_size(
                get_cache_setting(cache_element, "boundary_alignment", str(4 << 20))
            )
            if boundary_alignment > smallest_queue_size:
                set_cache_setting(cache_element, "boundary_alignment", str(smallest_queue_size))


def add_single_cluster(
    existing_nodes: list[str],
    next_cluster: ET.Element,
):
    number_elements = (
        1 if random.randint(1, 4) == 1 else random.randint(1, len(existing_nodes))
    )
    next_shard_xml = None
    single_shard = random.randint(1, 100) <= 20

    input_nodes = list(existing_nodes)  # Do deep copy
    random.shuffle(input_nodes)
    # Add secret
    if random.randint(1, 100) <= 30:
        secret_xml = ET.SubElement(next_cluster, "secret")
        secret_xml.text = generate_xml_safe_string(random.randint(1, 128))
    # Add allow_distributed_ddl_queries
    if random.randint(1, 100) <= 16:
        allow_ddl_xml = ET.SubElement(next_cluster, "allow_distributed_ddl_queries")
        allow_ddl_xml.text = "false" if random.randint(1, 4) <= 3 else "true"

    # `Cluster` requires a name on every shard or on none, unique and non-empty
    named_shards = random.randint(1, 100) <= 20
    for j in range(0, number_elements):
        if next_shard_xml is None or (not single_shard and random.randint(1, 3) == 1):
            next_shard_xml = ET.SubElement(next_cluster, "shard")
            # Add internal replication
            if random.randint(1, 100) <= 40:
                internal_replication_xml = ET.SubElement(
                    next_shard_xml, "internal_replication"
                )
                internal_replication_xml.text = (
                    "false" if random.randint(1, 4) <= 3 else "true"
                )
            if random.randint(1, 100) <= 30:
                ET.SubElement(next_shard_xml, "weight").text = str(random.randint(0, 5))
            if named_shards:
                ET.SubElement(next_shard_xml, "name").text = (
                    f"shard_{len(next_cluster.findall('shard'))}"
                )
        next_replica_xml = ET.SubElement(next_shard_xml, "replica")
        next_host_xml = ET.SubElement(next_replica_xml, "host")
        next_host_xml.text = input_nodes[j]
        next_port_xml = ET.SubElement(next_replica_xml, "port")
        if random.randint(1, 100) <= 25:
            secure_xml = ET.SubElement(next_replica_xml, "secure")
            secure_xml.text = "1"
            next_port_xml.text = "9440"
        else:
            next_port_xml.text = "9000"
        if random.randint(1, 100) <= 30:
            ET.SubElement(next_replica_xml, "priority").text = str(random.randint(0, 10))
        if random.randint(1, 100) <= 30:
            ET.SubElement(next_replica_xml, "compression").text = str(
                random.randint(0, 1)
            )
        if random.randint(1, 100) <= 20:
            # Only capabilities any server negotiates with: a mandatory `chunked` fails against
            # a server that does not offer it
            proto_caps_xml = ET.SubElement(next_replica_xml, "proto_caps")
            for direction in ("send", "recv"):
                ET.SubElement(proto_caps_xml, direction).text = random.choice(
                    ["notchunked", "notchunked_optional", "chunked_optional"]
                )

    # "Cluster with zero weight on all shards is prohibited"
    weights = [shard.find("weight") for shard in next_cluster.findall("shard")]
    if all(w is not None and w.text == "0" for w in weights):
        weights[0].text = "1"


class ClusterPropertiesGroup(PropertiesGroup):

    def apply_properties(
        self,
        top_root: ET.Element,
        property_element: ET.Element,
        args,
        cluster: ClickHouseCluster,
        is_private_binary: bool,
    ):
        existing_nodes = [f"node{i}" for i in range(0, len(args.replica_values))]

        # Remove default clusters
        if random.randint(1, 2) == 1:
            remove_element(property_element, "default")
        if random.randint(1, 2) == 1:
            remove_element(property_element, "all_groups.default")

        lower_bound, upper_bound = args.number_servers
        number_clusters = random.randint(lower_bound, upper_bound)
        for i in range(0, number_clusters):
            add_single_cluster(
                existing_nodes,
                ET.SubElement(property_element, f"cluster{i}"),
            )


def add_single_disk(
    i: int,
    args,
    cluster: ClickHouseCluster,
    next_disk: ET.Element,
    backups_element: ET.Element,
    disk_type: str,
    created_disks_types: list[tuple[int, str]],
    is_private_binary: bool,
    readonly_disks: set[int],
) -> tuple[int, str, str, str]:
    prev_disk = 0
    if disk_type in ("cache", "encrypted"):
        iter_prev_disk = prev_disk = random.choice(range(0, i))

        # Cannot create encrypted disk on web storage
        # Cannot create cached disk on local storage or encrypted disk
        while created_disks_types[iter_prev_disk][1] in ("cache", "encrypted"):
            if (
                created_disks_types[iter_prev_disk][1] == "encrypted"
                and disk_type == "cache"
            ):
                disk_type = "object_storage"
                break
            iter_prev_disk = created_disks_types[iter_prev_disk][0]
        if created_disks_types[iter_prev_disk][1] == "web" and disk_type == "encrypted":
            disk_type = "cache"
        elif created_disks_types[iter_prev_disk][1] == "local_disk" and disk_type == "cache":
            # A cache wraps only `DiskObjectStorage` (local object storage included), not a `local` disk
            disk_type = "object_storage"

    # Add a single disk
    disk_type_xml = ET.SubElement(next_disk, "type")
    disk_type_xml.text = disk_type

    allowed_disk_xml = ET.SubElement(backups_element, "allowed_disk")
    allowed_disk_xml.text = f"disk{i}"
    final_type = disk_type
    final_super_type = disk_type
    final_metadata_type = "local"  # default

    if disk_type == "object_storage":
        object_storages = ["local"]
        if args.with_minio:
            object_storages.append("s3")
            # Its default metadata type is `keeper`, which needs ZooKeeper
            if is_private_binary and args.with_zookeeper:
                # Increased probability
                object_storages.extend(
                    ["s3_with_keeper", "s3_with_keeper", "s3_with_keeper"]
                )
        if args.with_azurite:
            object_storages.append("azure")
        if args.with_nginx:
            object_storages.append("web")
        final_type = object_storage_type = random.choice(object_storages)
        object_storage_type_xml = ET.SubElement(next_disk, "object_storage_type")
        object_storage_type_xml.text = object_storage_type

        # Set disk metadata type
        metadata_type = (
            "keeper"
            if object_storage_type == "s3_with_keeper"
            else "web" if object_storage_type == "web" else "local"
        )
        if random.randint(1, 100) <= 70:
            possible_metadata_types = (
                ["plain", "web"]
                if object_storage_type == "web"
                else ["local", "plain", "plain_rewritable"]
            )
            if is_private_binary and args.with_zookeeper and object_storage_type != "web":
                # Increased probability
                possible_metadata_types.extend(["keeper", "keeper", "keeper"])
            metadata_type = random.choice(possible_metadata_types)
        metadata_xml = ET.SubElement(next_disk, "metadata_type")
        metadata_xml.text = metadata_type
        final_metadata_type = metadata_type

        # Add endpoint info
        if object_storage_type in ("s3", "s3_with_keeper"):
            endpoint_xml = ET.SubElement(next_disk, "endpoint")
            endpoint_xml.text = f"http://{cluster.minio_host}:{cluster.minio_port}/{cluster.minio_bucket}/data{i}"
            access_key_id_xml = ET.SubElement(next_disk, "access_key_id")
            access_key_id_xml.text = "minio"
            secret_access_key_xml = ET.SubElement(next_disk, "secret_access_key")
            secret_access_key_xml.text = cluster.minio_secret_key
        elif object_storage_type == "azure":
            endpoint_xml = ET.SubElement(next_disk, "endpoint")
            endpoint_xml.text = f"http://{cluster.azurite_host}:{cluster.azurite_port}/{cluster.azurite_account}/data{i}"
            account_name_xml = ET.SubElement(next_disk, "account_name")
            account_name_xml.text = cluster.azurite_account
            account_key_xml = ET.SubElement(next_disk, "account_key")
            account_key_xml.text = cluster.azurite_key
            # The Keeper metadata of an Azure disk lives under this prefix, by default the root
            # that every such disk would share
            if metadata_type == "keeper":
                ET.SubElement(next_disk, "common_key_prefix_for_azure").text = f"data{i}/"
        elif object_storage_type == "web":
            endpoint_xml = ET.SubElement(next_disk, "endpoint")
            endpoint_xml.text = (
                f"http://{cluster.nginx_host}:{NGINX_INTERNAL_PORT}/data{i}/"
            )
        elif object_storage_type == "local":
            path_xml = ET.SubElement(next_disk, "path")
            path_xml.text = f"/var/lib/clickhouse/disk{i}/"
            allowed_path_xml = ET.SubElement(backups_element, "allowed_path")
            allowed_path_xml.text = f"/var/lib/clickhouse/disk{i}/"

        # Add a endpoint_subpath, read only by the S3 and Azure object storages
        if (
            metadata_type == "plain_rewritable"
            and object_storage_type in ("s3", "s3_with_keeper", "azure")
            and random.randint(1, 100) <= 70
        ):
            endpoint_subpath_xml = ET.SubElement(next_disk, "endpoint_subpath")
            endpoint_subpath_xml.text = (
                f"node{random.choice(range(0, len(args.replica_values)))}"
            )

        # Add storage settings
        dict_entry = (
            "s3" if object_storage_type == "s3_with_keeper" else object_storage_type
        )
        if object_storages_properties[dict_entry] and random.randint(1, 100) <= 70:
            storage_properties = {
                name: generator
                for name, generator in object_storages_properties[dict_entry].items()
                if metadata_type in metadata_type_properties.get(name, {metadata_type})
            }
            if storage_properties:
                apply_properties_recursively(next_disk, storage_properties)
        # Only the Keeper metadata storage reads these, `s3_with_keeper` may have another metadata type
        if is_private_binary and metadata_type == "keeper":
            if random.randint(1, 100) <= 70:
                metadata_xml = ET.SubElement(next_disk, "metadata_background_cleanup")
                apply_properties_recursively(metadata_xml, metadata_cleanup_properties)
            if random.randint(1, 100) <= 50:
                apply_properties_recursively(next_disk, keeper_metadata_properties)
        if random.randint(1, 100) <= 50:
            apply_properties_recursively(next_disk, object_storage_disk_properties)
    elif disk_type == "local":
        path_xml = ET.SubElement(next_disk, "path")
        path_xml.text = f"/var/lib/clickhouse/disk{i}/"
        allowed_path_xml = ET.SubElement(backups_element, "allowed_path")
        allowed_path_xml.text = f"/var/lib/clickhouse/disk{i}/"
        final_type = final_super_type = "local_disk"
    elif disk_type == "s3_with_keeper":
        endpoint_xml = ET.SubElement(next_disk, "endpoint")
        endpoint_xml.text = f"http://{cluster.minio_host}:{cluster.minio_port}/{cluster.minio_bucket}/data{i}"
        access_key_id_xml = ET.SubElement(next_disk, "access_key_id")
        access_key_id_xml.text = "minio"
        secret_access_key_xml = ET.SubElement(next_disk, "secret_access_key")
        secret_access_key_xml.text = cluster.minio_secret_key

        # Add storage settings, a `DiskObjectStorage` with Keeper metadata
        if random.randint(1, 100) <= 70:
            apply_properties_recursively(next_disk, keeper_metadata_properties)
        if random.randint(1, 100) <= 70:
            metadata_xml = ET.SubElement(next_disk, "metadata_background_cleanup")
            apply_properties_recursively(metadata_xml, metadata_cleanup_properties)
        if random.randint(1, 100) <= 50:
            apply_properties_recursively(next_disk, object_storage_disk_properties)
        final_metadata_type = "keeper"
    elif disk_type in ("cache", "encrypted"):
        disk_xml = ET.SubElement(next_disk, "disk")
        disk_xml.text = f"disk{prev_disk}"
        if disk_type == "cache":
            path_xml = ET.SubElement(next_disk, "path")
            path_xml.text = f"/var/lib/clickhouse/disk{i}/"
            allowed_path_xml = ET.SubElement(backups_element, "allowed_path")
            allowed_path_xml.text = f"/var/lib/clickhouse/disk{i}/"
        elif random.randint(1, 2) == 1 and iter_prev_disk not in readonly_disks:
            # The path of an encrypted disk is relative to the disk it wraps (`DiskEncrypted` uses
            # `wrapped_disk->getPath() + path`). An absolute path is rejected by object storage disks
            # with `PATH_ACCESS_DENIED`, and the server refuses to start. A readonly disk cannot
            # create the directory, so the server would not start either.
            path_xml = ET.SubElement(next_disk, "path")
            path_xml.text = f"disk{i}/"

        if disk_type == "cache":
            add_cache_size(next_disk)

            # Add random settings
            if random.randint(1, 100) <= 70:
                apply_properties_recursively(next_disk, cache_storage_properties)
            normalize_cache_properties(next_disk)
        else:
            enc_algorithm = random.choice(["aes_128_ctr", "aes_192_ctr", "aes_256_ctr"])
            algorithm_xml = ET.SubElement(next_disk, "algorithm")
            algorithm_xml.text = enc_algorithm

            def add_key(attrib: dict[str, str]):
                if enc_algorithm == "aes_128_ctr":
                    key_xml = ET.SubElement(next_disk, "key", attrib=attrib)
                    key_xml.text = "".join([random.choice("0123456789") for _ in range(16)])
                else:
                    key_hex_xml = ET.SubElement(next_disk, "key_hex", attrib=attrib)
                    key_hex_xml.text = "".join(
                        [
                            random.choice("abcdef0123456789")
                            for _ in range(48 if enc_algorithm == "aes_192_ctr" else 64)
                        ]
                    )

            if random.randint(1, 100) <= 30:
                # Key rotation: unique ids, and exactly one way to name the current key
                key_ids = random.sample(range(0, 100), random.randint(2, 3))
                for key_id in key_ids:
                    add_key({"id": str(key_id)})
                ET.SubElement(next_disk, "current_key_id").text = str(random.choice(key_ids))
            else:
                add_key({})

    if disk_type != "cache" and random.randint(1, 100) <= 50:
        kind = (
            f"object_storage/{final_type}"
            if disk_type == "object_storage"
            else disk_type
        )
        disk_properties = dict(all_disks_properties)
        for name, (generator, kinds) in disk_kind_properties.items():
            if kind in kinds:
                disk_properties[name] = generator
        apply_properties_recursively(next_disk, disk_properties)
        free_space_ratio = next_disk.find("keep_free_space_ratio")
        if free_space_ratio is not None and next_disk.find("keep_free_space_bytes") is not None:
            next_disk.remove(free_space_ratio)
    return (prev_disk, final_type, final_super_type, final_metadata_type)


class DiskPropertiesGroup(PropertiesGroup):

    def apply_properties(
        self,
        top_root: ET.Element,
        property_element: ET.Element,
        args,
        cluster: ClickHouseCluster,
        is_private_binary: bool,
    ):
        disk_element = ET.SubElement(property_element, "disks")
        backups_element = ET.SubElement(top_root, "backups")
        disks_table_engines = ET.SubElement(top_root, "allowed_disks_for_table_engines")
        lower_bound, upper_bound = args.number_disks
        number_disks = random.randint(lower_bound, upper_bound)
        number_policies = 0

        allowed_disk_xml = ET.SubElement(backups_element, "allowed_disk")
        allowed_disk_xml.text = "default"
        created_disks_types = []
        readonly_disks = set()
        created_cache_disks = []
        created_keeper_disks = []
        safe_for_database_disk = []

        for i in range(0, number_disks):
            possible_types = (
                ["object_storage", "object_storage", "local"]
                if i == 0
                else ["object_storage", "object_storage", "cache", "encrypted", "local"]
            )
            if args.with_minio and is_private_binary and args.with_zookeeper:
                # Increase probability
                possible_types.extend(
                    ["s3_with_keeper", "s3_with_keeper", "s3_with_keeper"]
                )
            disk_xml_elem = ET.SubElement(disk_element, f"disk{i}")
            next_created_disk_pair = add_single_disk(
                i,
                args,
                cluster,
                disk_xml_elem,
                backups_element,
                random.choice(possible_types),
                created_disks_types,
                is_private_binary,
                readonly_disks,
            )
            created_disks_types.append(next_created_disk_pair)
            if disk_xml_elem.findtext("readonly") == "1":
                readonly_disks.add(i)
            if next_created_disk_pair[1] == "cache":
                created_cache_disks.append(i)
            elif (
                is_private_binary
                and args.set_shared_mergetree_disk
                and disk_xml_elem.findtext("readonly") != "1"
                and (
                    next_created_disk_pair[2] == "s3_with_keeper"
                    # SharedMergeTree needs Keeper metadata on shared storage, so not `local`
                    or (
                        next_created_disk_pair[2] == "object_storage"
                        and next_created_disk_pair[1] in ("s3", "s3_with_keeper", "azure")
                        and next_created_disk_pair[3] == "keeper"
                    )
                )
            ):
                created_keeper_disks.append(i)
            if (
                next_created_disk_pair[3] == "local"
                and next_created_disk_pair[2] not in ("cache", "encrypted")
                and disk_xml_elem.findtext("readonly") != "1"
            ):
                safe_for_database_disk.append(i)

        # Allow any disk in any table engine
        disks_table_engines.text = ",".join(
            ["default"] + [f"disk{i}" for i in range(0, number_disks)]
        )
        # Add policies sometimes
        if number_disks > 0 and random.randint(1, 100) <= args.add_policy_settings_prob:

            def root_disk(j: int) -> int:
                # The disk a cache or encrypted disk ends up storing its data on
                while created_disks_types[j][1] in ("cache", "encrypted"):
                    j = created_disks_types[j][0]
                return j

            policies_element = ET.SubElement(property_element, "policies")
            lower_bound, upper_bound = args.number_disks
            number_policies = random.randint(lower_bound, upper_bound)

            for i in range(0, number_policies):
                next_policy_xml = ET.SubElement(policies_element, f"policy{i}")
                volumes_xml = ET.SubElement(next_policy_xml, "volumes")
                main_xml = None
                volume_counter = 0

                # Wrapper disks are allowed, but never next to another disk on the same storage:
                # both would hold the parts under the same relative paths
                candidates = list(range(0, number_disks))
                random.shuffle(candidates)
                input_disks = []
                used_roots = set()
                for j in candidates:
                    if root_disk(j) not in used_roots:
                        used_roots.add(root_disk(j))
                        input_disks.append(j)
                number_elements = (
                    1
                    if random.randint(1, 2) == 1
                    else random.randint(1, len(input_disks))
                )
                for i in range(0, number_elements):
                    if main_xml is None or random.randint(1, 3) == 1:
                        if main_xml is not None and random.randint(1, 100) <= 70:
                            add_volume_properties(main_xml)
                        main_xml = ET.SubElement(volumes_xml, f"volume{volume_counter}")
                        volume_counter += 1
                    disk_xml = ET.SubElement(main_xml, "disk")
                    disk_xml.text = f"disk{input_disks[i]}"
                if main_xml is not None and random.randint(1, 100) <= 70:
                    add_volume_properties(main_xml)
                # Assign volume_priority as a valid permutation of 1..N (no gaps allowed)
                if volume_counter > 0 and random.randint(1, 100) <= 20:
                    priorities = list(range(1, volume_counter + 1))
                    random.shuffle(priorities)
                    for idx, vol_xml in enumerate(volumes_xml):
                        prio_xml = ET.SubElement(vol_xml, "volume_priority")
                        prio_xml.text = str(priorities[idx])
                if random.randint(1, 100) <= 70:
                    apply_properties_recursively(next_policy_xml, policy_properties)

        allowed_path_xml1 = ET.SubElement(backups_element, "allowed_path")
        allowed_path_xml1.text = "/var/lib/clickhouse/"
        allowed_path_xml2 = ET.SubElement(backups_element, "allowed_path")
        allowed_path_xml2.text = "/var/lib/clickhouse/user_files/"
        if random.randint(1, 100) <= 70:
            apply_properties_recursively(backups_element, backup_properties)

        if (
            top_root.find("temporary_data_in_cache") is None
            and top_root.find("tmp_policy") is None
            and top_root.find("tmp_path") is None
        ):
            next_opt = random.randint(1, 100)

            if len(created_cache_disks) > 0 and next_opt <= 40:
                chosen_cache_disk = random.choice(created_cache_disks)
                temporary_cache_xml = ET.SubElement(top_root, "temporary_data_in_cache")
                temporary_cache_xml.text = f"disk{chosen_cache_disk}"
                # load_metadata_asynchronously is disallowed when the cache disk is used
                # as temporary storage
                tmp_disk_xml = disk_element.find(f"disk{chosen_cache_disk}")
                if tmp_disk_xml is not None:
                    lma_xml = tmp_disk_xml.find("load_metadata_asynchronously")
                    if lma_xml is not None:
                        tmp_disk_xml.remove(lma_xml)
            else:
                tmp_path_xml = ET.SubElement(top_root, "tmp_path")
                tmp_path_xml.text = "/var/lib/clickhouse/tmp/"
        # Set disk for SMTs
        if top_root.find("shared_merge_tree") is None and len(created_keeper_disks) > 0:
            smt_element = ET.SubElement(top_root, "shared_merge_tree")
            disk_element = ET.SubElement(smt_element, "disk")
            disk_element.text = f"disk{random.choice(created_keeper_disks)}"
        # Optionally set database disk
        if (
            top_root.find("database_disk") is None
            and len(safe_for_database_disk) > 0
            and random.randint(1, 100) <= 30
        ):
            dbd_element = ET.SubElement(top_root, "database_disk")
            disk_element = ET.SubElement(dbd_element, "disk")
            disk_element.text = f"disk{random.choice(safe_for_database_disk)}"
        # Add custom_local_disks_base_directory
        if top_root.find("custom_local_disks_base_directory") is None:
            clddb_element = ET.SubElement(top_root, "custom_local_disks_base_directory")
            clddb_element.text = "/var/lib/clickhouse/disks/"


def add_cache_size(cache_xml: ET.Element):
    # `FileCacheSettings::validate` wants exactly one of the two, the ratio in (0, 1]. Kept small:
    # the ratio is of the host disk, which the cache could otherwise fill.
    if random.randint(1, 100) <= 20:
        ET.SubElement(cache_xml, "max_size_ratio_to_total_space").text = str(
            random.choice([0.001, 0.005, 0.01, 0.05])
        )
    else:
        ET.SubElement(cache_xml, "max_size").text = file_size_value(100, 4, 5)()


def add_single_cache(i: int, next_cache: ET.Element):
    add_cache_size(next_cache)
    path_xml = ET.SubElement(next_cache, "path")
    path_xml.text = f"/var/lib/clickhouse/fcache{i}/"

    # Add random settings
    if random.randint(1, 100) <= 70:
        apply_properties_recursively(next_cache, cache_storage_properties)
    normalize_cache_properties(next_cache)


class CachePropertiesGroup(PropertiesGroup):

    def apply_properties(
        self,
        top_root: ET.Element,
        property_element: ET.Element,
        args,
        cluster: ClickHouseCluster,
        is_private_binary: bool,
    ):
        lower_bound, upper_bound = args.number_caches
        number_caches = random.randint(lower_bound, upper_bound)
        for i in range(0, number_caches):
            add_single_cache(i, ET.SubElement(property_element, f"fcache{i}"))


class KeeperMapPropertiesGroup(PropertiesGroup):

    def apply_properties(
        self,
        top_root: ET.Element,
        property_element: ET.Element,
        args,
        cluster: ClickHouseCluster,
        is_private_binary: bool,
    ):
        property_element.text = "/keeper_map_tables"


class TransactionsPropertiesGroup(PropertiesGroup):

    def apply_properties(
        self,
        top_root: ET.Element,
        property_element: ET.Element,
        args,
        cluster: ClickHouseCluster,
        is_private_binary: bool,
    ):
        property_element.text = "1"


class EncryptionCodecsPropertiesGroup(PropertiesGroup):

    def apply_properties(
        self,
        top_root: ET.Element,
        property_element: ET.Element,
        args,
        cluster: ClickHouseCluster,
        is_private_binary: bool,
    ):
        # Keys for the `AES_128_GCM_SIV` and `AES_256_GCM_SIV` codecs BuzzHouse
        # generates; without them any CREATE using these codecs fails
        for method, key_bytes in (("aes_128_gcm_siv", 16), ("aes_256_gcm_siv", 32)):
            method_xml = ET.SubElement(property_element, method)
            nkeys = random.randint(1, 3)
            for i in range(nkeys):
                key_xml = ET.SubElement(method_xml, "key_hex")
                key_xml.set("id", str(i))
                key_xml.text = random.randbytes(key_bytes).hex()
            # Mandatory with multiple keys, optional with a single id=0 key
            if nkeys > 1 or random.randint(1, 2) == 1:
                current_key_id_xml = ET.SubElement(method_xml, "current_key_id")
                current_key_id_xml.text = str(random.randint(0, nkeys - 1))
            if random.randint(1, 2) == 1:
                nonce_xml = ET.SubElement(method_xml, "nonce_hex")
                nonce_xml.text = random.randbytes(12).hex()


class DistributedDDLPropertiesGroup(PropertiesGroup):

    def apply_properties(
        self,
        top_root: ET.Element,
        property_element: ET.Element,
        args,
        cluster: ClickHouseCluster,
        is_private_binary: bool,
    ):
        path_xml = ET.SubElement(property_element, "path")
        path_xml.text = "/clickhouse/task_queue/ddl"
        replicas_path_xml = ET.SubElement(property_element, "replicas_path")
        replicas_path_xml.text = "/clickhouse/task_queue/replicas"
        apply_properties_recursively(property_element, distributed_properties, 0)


class DistributedQueryPropertiesGroup(PropertiesGroup):

    def apply_properties(
        self,
        top_root: ET.Element,
        property_element: ET.Element,
        args,
        cluster: ClickHouseCluster,
        is_private_binary: bool,
    ):
        next_opt = random.randint(1, 3)

        # Streaming exchange server for distributed plan execution. The port only
        # takes effect when at least one listen host is configured, otherwise the
        # server logs an error and skips starting the exchange server.
        if next_opt in (1, 3):
            port_xml = ET.SubElement(property_element, "streaming_exchange_port")
            port_xml.text = "9555"
            listen_host_xml = ET.SubElement(
                property_element, "streaming_exchange_listen_host"
            )
            listen_host_xml.text = "0.0.0.0"
            if random.randint(1, 2) == 1:
                listen_host2_xml = ET.SubElement(
                    property_element, "streaming_exchange_listen_host"
                )
                listen_host2_xml.text = "::"
        # Object storage for distributed-plan temporary files. `endpoint_subpath`
        # is read unconditionally when the section is present, so always set it.
        if next_opt in (2, 3):
            storage_xml = ET.SubElement(property_element, "temporary_files_storage")
            storage_types = ["local"]
            if args.with_minio:
                storage_types.extend(["s3", "s3"])
            storage_type = random.choice(storage_types)
            type_xml = ET.SubElement(storage_xml, "type")
            type_xml.text = storage_type
            if storage_type == "s3":
                endpoint_xml = ET.SubElement(storage_xml, "endpoint")
                endpoint_xml.text = f"http://{cluster.minio_host}:{cluster.minio_port}/{cluster.minio_bucket}/dqtmp"
                access_key_id_xml = ET.SubElement(storage_xml, "access_key_id")
                access_key_id_xml.text = "minio"
                secret_access_key_xml = ET.SubElement(storage_xml, "secret_access_key")
                secret_access_key_xml.text = cluster.minio_secret_key
            else:
                path_xml = ET.SubElement(storage_xml, "path")
                path_xml.text = "/var/lib/clickhouse/dqtmp/"
            endpoint_subpath_xml = ET.SubElement(storage_xml, "endpoint_subpath")
            endpoint_subpath_xml.text = "distributed_query_temp_files/"


class SharedCatalogPropertiesGroup(PropertiesGroup):

    def apply_properties(
        self,
        top_root: ET.Element,
        property_element: ET.Element,
        args,
        cluster: ClickHouseCluster,
        is_private_binary: bool,
    ):
        shared_settings = {
            "delay_before_drop_intention_seconds": threshold_generator(
                0.2, 0.2, 0, 60, allow_unlimited=False
            ),
            "delay_before_drop_table_seconds": threshold_generator(
                0.2, 0.2, 0, 60, allow_unlimited=False
            ),
            "drop_ignore_inactive_replica_after_seconds": threshold_generator(
                0.2, 0.2, 0, 60, allow_unlimited=False
            ),
            "drop_local_thread_pool_size": threads_lambda,
            "drop_lock_duration_seconds": threshold_generator(
                0.2, 0.2, 0, 60, allow_unlimited=False
            ),
            "drop_zookeeper_thread_pool_size": threads_lambda,
            "force_remove_is_active": true_false_lambda,
            # 0 retries the startup forever, otherwise the server exits after that many failures
            "max_startup_failures": lambda: random.randint(0, 10),
            # "migration_from_database_replicated": true_false_lambda, not suitable for testing
            "optimize_active_replicas": true_false_lambda,
            "state_application_thread_pool_size": threads_lambda,
            "state_fetch_failures_before_full_fetch": lambda: random.randint(0, 10),
        }
        # Every node shares this config, and the default `{replica}` must be unique, or the
        # catalog makes the server exit with `REPLICA_ALREADY_EXISTS`
        if len(set(args.replica_values)) != len(args.replica_values):
            ET.SubElement(property_element, "replica_name").text = "{shard}_{replica}"
        remote_servers = top_root.find("remote_servers")
        cluster_name_choices = get_cluster_names(remote_servers)
        if cluster_name_choices and random.randint(1, 100) <= 75:
            if remote_servers is None or remote_servers.find("default") is None:
                # The default cluster was not removed. It is missing from this element but
                # inherited from `programs/server/config.xml`, and Dolor nodes use
                # `copy_common_configs=False`, so the `<remote_servers remove="remove"/>` of
                # `0_common_instance_config.xml` never drops it - only a marker written here.
                cluster_name_choices.append("default")
            shared_settings["cluster_name"] = lambda: random.choice(
                cluster_name_choices
            )
        apply_properties_recursively(property_element, shared_settings, 0)


class DatabaseReplicatedGroup(PropertiesGroup):

    def apply_properties(
        self,
        top_root: ET.Element,
        property_element: ET.Element,
        args,
        cluster: ClickHouseCluster,
        is_private_binary: bool,
    ):
        replicated_settings = {
            "allow_skipping_old_temporary_tables_ddls_of_refreshable_materialized_views": true_false_lambda,
            "check_consistency": true_false_lambda,
            "internal_replication": true_false_lambda,
            "logs_to_keep": threshold_generator(0.2, 0.2, 1, 3000),
            "max_broken_tables_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
            "max_retries_before_automatic_recovery": threshold_generator(
                0.2, 0.2, 0, 20, allow_unlimited=False
            ),
            # No unlimited: the server adds it to a log pointer, and 2**64-1 wraps the sum,
            # marking a synced replica unsynced (LOGICAL_ERROR 'our_log_ptr < max_log_ptr').
            "max_replication_lag_to_enqueue": threshold_generator(
                0.2, 0.2, 1, 200, allow_unlimited=False
            ),
            # How long a query waits for its entry on the replicas, short values time it out
            "wait_entry_commited_timeout_sec": threshold_generator(
                0.2, 0.2, 1, 600, allow_unlimited=False
            ),
        }
        apply_properties_recursively(property_element, replicated_settings, 0)


class LogTablePropertiesGroup(PropertiesGroup):

    def __init__(
        self, _log_table: str, _def_max_size_rows: int, _def_reserved_size_rows: int
    ):
        super().__init__()
        self.log_table: str = _log_table
        self.def_max_size_rows: int = _def_max_size_rows
        self.def_reserved_size_rows: int = _def_reserved_size_rows

    def apply_properties(
        self,
        top_root: ET.Element,
        property_element: ET.Element,
        args,
        cluster: ClickHouseCluster,
        is_private_binary: bool,
    ):
        database_xml = ET.SubElement(property_element, "database")
        database_xml.text = "system"
        table_xml = ET.SubElement(property_element, "table")
        table_xml.text = self.log_table

        log_table_properties = {
            "buffer_size_rows_flush_threshold": threshold_generator(0.2, 0.2, 0, 10000),
            "flush_interval_milliseconds": threshold_generator(
                0.2, 0.2, 1, 10000, allow_unlimited=False
            ),
            "flush_on_crash": true_false_lambda,
            # Setting these may crash the server
            # "max_size_rows": threshold_generator(0.2, 0.2, 1, 10000),
            # "reserved_size_rows": threshold_generator(0.2, 0.2, 1, 10000),
        }
        if self.log_table == "text_log":
            # Pinned to the most verbose level, and written directly because
            # `apply_properties_recursively` samples: at `error` the health check's `Warning`
            # patterns never reach the table and it under-reports without saying so.
            level_xml = ET.SubElement(property_element, "level")
            level_xml.text = "test"
        elif self.log_table == "trace_log":
            log_table_properties["symbolize"] = true_false_lambda
        elif self.log_table == "metric_log" and random.randint(1, 100) <= 70:
            # `bucketed` is the default; `transposed` and `bucketed` serve
            # `system.metric_log` with their own log class
            schema_type_xml = ET.SubElement(property_element, "schema_type")
            schema_type_xml.text = random.choice(
                ["wide", "transposed", "transposed_with_wide_view", "bucketed"]
            )
        elif self.log_table == "transposed_metric_log":
            # Created only with this `schema_type`; the default ("bucketed") makes the section a no-op
            schema_type_xml = ET.SubElement(property_element, "schema_type")
            schema_type_xml.text = "transposed"
        apply_properties_recursively(property_element, log_table_properties, 0)
        # max_size_rows (default 1048576) cannot be smaller than reserved_size_rows (default 8192)
        max_size_rows_xml = property_element.find("max_size_rows")
        reserved_size_rows_xml = property_element.find("reserved_size_rows")
        if max_size_rows_xml is not None or reserved_size_rows_xml is not None:
            max_size_rows_value = (
                self.def_max_size_rows
                if (max_size_rows_xml is None or max_size_rows_xml.text is None)
                else int(max_size_rows_xml.text)
            )
            reserved_size_rows_value = (
                self.def_reserved_size_rows
                if (
                    reserved_size_rows_xml is None
                    or reserved_size_rows_xml.text is None
                )
                else int(reserved_size_rows_xml.text)
            )
            if max_size_rows_value < reserved_size_rows_value:
                max_size_rows_xml = (
                    ET.SubElement(property_element, "max_size_rows")
                    if max_size_rows_xml is None
                    else max_size_rows_xml
                )
                max_size_rows_xml.text = str(
                    max(max_size_rows_value, reserved_size_rows_value)
                )


def add_ssl_settings(next_ssl: ET.Element):
    certificate_xml = ET.SubElement(next_ssl, "certificateFile")
    private_key_xml = ET.SubElement(next_ssl, "privateKeyFile")
    if random.randint(1, 2) == 1:
        certificate_xml.text = "/etc/clickhouse-server/config.d/server.crt"
        private_key_xml.text = "/etc/clickhouse-server/config.d/server.key"
    else:
        certificate_xml.text = "/etc/clickhouse-server/config.d/server-cert.pem"
        private_key_xml.text = "/etc/clickhouse-server/config.d/server-key.pem"
        ca_config_xml = ET.SubElement(next_ssl, "caConfig")
        ca_config_xml.text = "/etc/clickhouse-server/config.d/ca-cert.pem"
    if random.randint(1, 2) == 1:
        dh_params_xml = ET.SubElement(next_ssl, "dhParamsFile")
        dh_params_xml.text = "/etc/clickhouse-server/config.d/dhparam.pem"

    if random.randint(1, 2) == 1:
        verification_xml = ET.SubElement(next_ssl, "verificationMode")
        verification_xml.text = random.choice(["none", "relaxed", "strict"])
    if random.randint(1, 2) == 1:
        load_ca_xml = ET.SubElement(next_ssl, "loadDefaultCAFile")
        load_ca_xml.text = random.choice(["true", "false"])
    if random.randint(1, 2) == 1:
        cache_sessions_xml = ET.SubElement(next_ssl, "cacheSessions")
        cache_sessions_xml.text = random.choice(["true", "false"])
    if random.randint(1, 2) == 1:
        prefer_server_ciphers_xml = ET.SubElement(next_ssl, "preferServerCiphers")
        prefer_server_ciphers_xml.text = random.choice(["true", "false"])
    if random.randint(1, 2) == 1:
        SSL_PROTOCOLS = ["sslv2", "sslv3", "tlsv1", "tlsv1_1", "tlsv1_2"]
        disabled_list_str = ""
        shuffled_protocols = list(SSL_PROTOCOLS)  # Do copy
        random.shuffle(shuffled_protocols)
        for i in range(0, random.randint(1, len(shuffled_protocols))):
            disabled_list_str += "" if i == 0 else ","
            disabled_list_str += shuffled_protocols[i]
        disabled_protocols_xml = ET.SubElement(next_ssl, "disableProtocols")
        disabled_protocols_xml.text = disabled_list_str


def modify_server_settings(
    args,
    cluster: ClickHouseCluster,
    is_private_binary: bool,
    input_config_path: str,
) -> tuple[bool, str, list[str]]:
    modified = False

    # Parse the existing XML file
    tree = ET.parse(input_config_path)
    root = tree.getroot()
    if root.tag != "clickhouse":
        raise Exception("<clickhouse> element not found")

    if root.find("tcp_port_secure") is None:
        modified = True
        secure_port_xml = ET.SubElement(root, "tcp_port_secure")
        secure_port_xml.text = "9440"
    if root.find("https_port") is None:
        modified = True
        https_port_xml = ET.SubElement(root, "https_port")
        https_port_xml.text = "8443"
    if args.with_arrowflight and root.find("arrowflight_port") is None:
        modified = True
        arrowflight_port_xml = ET.SubElement(root, "arrowflight_port")
        arrowflight_port_xml.text = "8888"
    if root.find("openSSL") is None:
        modified = True
        openssl_xml = ET.SubElement(root, "openSSL")
        server_xml = ET.SubElement(openssl_xml, "server")
        add_ssl_settings(server_xml)

        client_xml = ET.SubElement(openssl_xml, "client")
        add_ssl_settings(client_xml)
        if random.randint(1, 2) == 1:
            invalid_handler_xml = ET.SubElement(client_xml, "invalidCertificateHandler")
            name_xml = ET.SubElement(invalid_handler_xml, "name")
            name_xml.text = random.choice(
                ["AcceptCertificateHandler", "RejectCertificateHandler"]
            )

    named_collections_xml = root.find("named_collections")
    if named_collections_xml is None:
        named_collections_xml = ET.SubElement(root, "named_collections")
        modified = True
    if args.with_minio and named_collections_xml.find("s3") is None:
        modified = True
        s3_xml = ET.SubElement(named_collections_xml, "s3")
        ET.SubElement(s3_xml, "url").text = (
            f"http://{cluster.minio_host}:{cluster.minio_port}/{cluster.minio_bucket}/"
        )
        ET.SubElement(s3_xml, "access_key_id").text = "minio"
        ET.SubElement(s3_xml, "secret_access_key").text = cluster.minio_secret_key
    if args.with_azurite and named_collections_xml.find("azure") is None:
        modified = True
        azure_xml = ET.SubElement(named_collections_xml, "azure")
        ET.SubElement(azure_xml, "account_name").text = cluster.azurite_account
        ET.SubElement(azure_xml, "account_key").text = cluster.azurite_key
        ET.SubElement(azure_xml, "container").text = cluster.azure_container_name
        ET.SubElement(azure_xml, "storage_account_url").text = (
            f"http://{cluster.azurite_host}:{cluster.azurite_port}/{cluster.azurite_account}"
        )
    if args.with_mysql and named_collections_xml.find("mysql_remote") is None:
        modified = True
        mysql_xml = ET.SubElement(named_collections_xml, "mysql_remote")
        ET.SubElement(mysql_xml, "host").text = cluster.mysql8_host
        ET.SubElement(mysql_xml, "port").text = str(cluster.mysql8_port)
        ET.SubElement(mysql_xml, "user").text = "root"
        ET.SubElement(mysql_xml, "password").text = mysql_pass
        ET.SubElement(mysql_xml, "database").text = "test"
    if args.with_postgresql and named_collections_xml.find("postgres_remote") is None:
        modified = True
        pg_xml = ET.SubElement(named_collections_xml, "postgres_remote")
        ET.SubElement(pg_xml, "host").text = cluster.postgres_host
        ET.SubElement(pg_xml, "port").text = str(cluster.postgres_port)
        ET.SubElement(pg_xml, "user").text = "postgres"
        ET.SubElement(pg_xml, "password").text = pg_pass
        ET.SubElement(pg_xml, "database").text = "test"
    if args.with_mongodb and named_collections_xml.find("mongo_remote") is None:
        modified = True
        mongo_xml = ET.SubElement(named_collections_xml, "mongo_remote")
        ET.SubElement(mongo_xml, "host").text = cluster.mongo_host
        ET.SubElement(mongo_xml, "port").text = str(MONGO_INTERNAL_PORT)
        ET.SubElement(mongo_xml, "user").text = "root"
        ET.SubElement(mongo_xml, "password").text = mongo_pass
        ET.SubElement(mongo_xml, "database").text = "test"
    if named_collections_xml.find("local") is None:
        modified = True
        ET.SubElement(named_collections_xml, "local")

    if "timezone" not in possible_properties:
        possible_timezones = get_system_timezones()
        if len(possible_timezones) > 0:
            possible_properties["timezone"] = lambda: random.choice(possible_timezones)
    if "cache_policy" not in cache_storage_properties:
        possible_policies = ["LRU", "SLRU"]
        if is_private_binary:
            possible_policies.extend(["LRU_OVERCOMMIT", "SLRU_OVERCOMMIT"])
        cache_storage_properties["cache_policy"] = lambda: random.choice(
            possible_policies
        )

    selected_properties = {}
    # Select random properties to the XML
    if random.randint(1, 100) <= args.server_settings_prob:
        selected_properties = sample_from_dict(
            possible_properties, random.randint(0, len(possible_properties))
        )
    if not args.with_zookeeper:
        # Without hosts, the client either throws or, with a load balancing set, divides by
        # the number of hosts (`ZooKeeperArgs`)
        selected_properties.pop("zookeeper", None)

    # Always set, unlike the sampled properties above: the default of 120s is four times the
    # window `dolor.py` allows before it force kills, so leaving it out reports every drain
    # slower than that window as a shutdown failure.
    if root.find("shutdown_wait_unfinished") is None:
        selected_properties["shutdown_wait_unfinished"] = possible_properties[
            "shutdown_wait_unfinished"
        ]
    if root.find("shutdown_wait_backups_and_restores") is None:
        selected_properties["shutdown_wait_backups_and_restores"] = possible_properties[
            "shutdown_wait_backups_and_restores"
        ]

    # Add remote server configurations
    if (
        root.find("remote_servers") is None
        and random.randint(1, 100) <= args.add_remote_server_settings_prob
    ):
        selected_properties["remote_servers"] = ClusterPropertiesGroup()

    # Add disk configurations
    if (
        root.find("storage_configuration") is None
        and root.find("backups") is None
        and root.find("allowed_disks_for_table_engines") is None
        and random.randint(1, 100) <= args.add_disk_settings_prob
    ):
        selected_properties["storage_configuration"] = DiskPropertiesGroup()

    # Add filesystem caches
    if (
        root.find("filesystem_caches") is None
        and random.randint(1, 100) <= args.add_filesystem_caches_prob
    ):
        selected_properties["filesystem_caches"] = CachePropertiesGroup()
    # Every generated cache path is under it, an absolute one outside would be rejected
    if root.find("filesystem_caches_path") is None and random.randint(1, 100) <= 20:
        selected_properties["filesystem_caches_path"] = lambda: "/var/lib/clickhouse/"

    # Add keeper_map_path_prefix
    if args.add_keeper_map_prefix and root.find("keeper_map_path_prefix") is None:
        selected_properties["keeper_map_path_prefix"] = KeeperMapPropertiesGroup()

    # Add experimental transactions
    if args.add_transactions and root.find("allow_experimental_transactions") is None:
        selected_properties["allow_experimental_transactions"] = (
            TransactionsPropertiesGroup()
        )

    # Add encryption codec keys
    if args.add_encryption_codecs and root.find("encryption_codecs") is None:
        selected_properties["encryption_codecs"] = EncryptionCodecsPropertiesGroup()

    # Add distributed_ddl
    if args.add_distributed_ddl and root.find("distributed_ddl") is None:
        selected_properties["distributed_ddl"] = DistributedDDLPropertiesGroup()

    # Add distributed_query settings (streaming exchange, temporary files storage)
    if args.add_distributed_query and root.find("distributed_query") is None:
        selected_properties["distributed_query"] = DistributedQueryPropertiesGroup()

    # Add log tables
    all_log_entries = []
    if args.add_log_tables:
        all_log_entries = [
            ("aggregated_zookeeper_log", 1048576, 8192),
            ("asynchronous_insert_log", 1048576, 8192),
            ("asynchronous_metric_log", 1048576, 8192),
            ("azure_queue_log", 1048576, 8192),
            ("background_schedule_pool_log", 1048576, 8192),
            ("backup_log", 1048576, 8192),
            ("blob_storage_log", 1048576, 8192),
            # Its default `schema_type` is the `bucketed` one it needs
            # ("bucketed_metric_log", 1048576, 8192),
            ("crash_log", 1024, 1024),
            ("dead_letter_queue", 1048576, 8192),
            ("delta_lake_metadata_log", 1048576, 8192),
            ("distributed_cache_log", 1048576, 8192),
            ("distributed_cache_server_log", 1048576, 8192),
            ("error_log", 1048576, 8192),
            ("filesystem_cache_log", 1048576, 8192),
            ("filesystem_read_prefetches_log", 1048576, 8192),
            ("iceberg_metadata_log", 1048576, 8192),
            ("metric_log", 1048576, 8192),
            ("opentelemetry_span_log", 1048576, 8192),
            ("predicate_statistics_log", 1048576, 8192),
            ("processors_profile_log", 1048576, 8192),
            ("query_metric_log", 1048576, 8192),
            ("query_thread_log", 1048576, 8192),
            ("query_views_log", 1048576, 8192),
            ("s3queue_log", 1048576, 8192),
            ("session_log", 1048576, 8192),
            ("trace_log", 1048576, 8192),
            ("transactions_info_log", 1048576, 8192),
            ("transposed_metric_log", 1048576, 8192),
            ("zookeeper_connection_log", 1048576, 8192),
            ("zookeeper_log", 1048576, 8192),
        ]
        if random.randint(1, 100) <= 70:
            all_log_entries = random.sample(
                all_log_entries, random.randint(1, len(all_log_entries))
            )

    # The oracles read these: the health check needs `part_log` and `text_log`, and its whole
    # query throws `UNKNOWN_TABLE` if either is missing; BuzzHouse reads `query_log` to compare
    # performance. Sampling them away silently turns those checks into no-ops.
    if args.add_log_tables or args.with_monitoring:
        all_log_entries += [
            ("part_log", 1048576, 8192),
            ("query_log", 1048576, 8192),
            ("text_log", 1048576, 8192),
        ]
    random.shuffle(all_log_entries)
    for entry in all_log_entries:
        if root.find(entry[0]) is None:
            selected_properties[entry[0]] = LogTablePropertiesGroup(
                entry[0], entry[1], entry[2]
            )

    # Add shared_database_catalog settings, required for shared catalog to work. It needs ZooKeeper,
    # and a unique replica name per node, which the `{shard}` and `{replica}` macros cannot give
    # when two nodes share both
    unique_nodes = len(set(zip(args.shard_values, args.replica_values))) == len(
        args.replica_values
    )
    if (
        args.add_shared_catalog
        and is_private_binary
        and args.with_zookeeper
        and unique_nodes
        and root.find("shared_database_catalog") is None
    ):
        selected_properties["shared_database_catalog"] = SharedCatalogPropertiesGroup()

    # Add Replicated databases settings
    if args.add_database_replicated and root.find("database_replicated") is None:
        selected_properties["database_replicated"] = DatabaseReplicatedGroup()

    # Shuffle selected properties and apply
    selected_properties = dict(
        random.sample(list(selected_properties.items()), len(selected_properties))
    )
    for setting, next_child in selected_properties.items():
        if root.find(setting) is None:
            modified = True
            new_element = ET.SubElement(root, setting)
            if isinstance(next_child, dict):
                apply_properties_recursively(new_element, next_child, 0)
                if setting == "zookeeper":
                    add_zookeeper_fallback_session_lifetime(new_element)
            elif isinstance(next_child, PropertiesGroup):
                next_child.apply_properties(
                    root, new_element, args, cluster, is_private_binary
                )
            else:
                new_element.text = str(next_child())

    if modified:
        # A maximum alone would be below the 100Mi default minimum, which `Server.cpp` rejects
        if (
            root.find("page_cache_max_size") is not None
            and root.find("page_cache_min_size") is None
        ):
            ET.SubElement(root, "page_cache_min_size").text = str(
                possible_properties["page_cache_min_size"]()
            )
        # The memory-pressure thresholds must be ordered, a missing one takes its default
        pressure_levels = [("elevated", 75), ("high", 90), ("critical", 95)]
        pressure_xmls = [
            root.find(f"reader_executor_memory_pressure_{level}_level_pct")
            for level, _ in pressure_levels
        ]
        if any(xml is not None for xml in pressure_xmls):
            values = sorted(
                int(xml.text) if xml is not None else default
                for xml, (_, default) in zip(pressure_xmls, pressure_levels)
            )
            for (level, _), xml, value in zip(pressure_levels, pressure_xmls, values):
                if xml is None:
                    xml = ET.SubElement(
                        root, f"reader_executor_memory_pressure_{level}_level_pct"
                    )
                xml.text = str(value)
        # Make sure `path` in distributed_ddl is set
        distributed_ddl_xml = root.find("distributed_ddl")
        if distributed_ddl_xml is not None and distributed_ddl_xml.find("path") is None:
            path_xml = ET.SubElement(distributed_ddl_xml, "path")
            path_xml.text = "/clickhouse/task_queue/ddl"
        # Make sure `zookeeper_path` in transaction_log is set
        transaction_log_xml = root.find("transaction_log")
        if (
            transaction_log_xml is not None
            and transaction_log_xml.find("zookeeper_path") is None
        ):
            zookeeper_path_xml = ET.SubElement(transaction_log_xml, "zookeeper_path")
            zookeeper_path_xml.text = "/clickhouse/txn"

    # Get the cluster names if generated, to be used in `users.xml` if needed
    cluster_names = get_cluster_names(root.find("remote_servers"))

    if modified:
        ET.indent(tree, space="    ", level=0)  # indent tree
        temp_path = None
        # Create a temporary file
        with tempfile.NamedTemporaryFile(
            dir=args.tmp_files_dir, prefix="config_", suffix=".xml", delete=False
        ) as temp_file:
            temp_path = temp_file.name
            # Write the modified XML to the temporary file
            tree.write(temp_path, encoding="utf-8", xml_declaration=True)
        return True, temp_path, cluster_names
    return False, input_config_path, cluster_names


distributed_cache_server_properties = {
    # The client may change its id between requests
    "ci_mode": true_false_lambda,
    # `graceful_shutdown_timeout_sec` is always set by `generate_distributed_cache_config`.
    "idle_connection_timeout_sec": threshold_generator(
        0.2, 0.2, 1, 600, allow_unlimited=False
    ),
    # Skips the availability zone detection
    "local": true_false_lambda,
    "poll_timeout_sec": threshold_generator(0.2, 0.2, 1, 60, allow_unlimited=False),
    "send_metrics_interval_ms": threshold_generator(
        0.2, 0.2, 100, 10000, allow_unlimited=False
    ),
    "slow_down_retry_after_ms": threshold_generator(0.2, 0.2, 0, 5000),
    "socket_receive_timeout_sec": threshold_generator(
        0.2, 0.2, 1, 300, allow_unlimited=False
    ),
    "socket_send_timeout_sec": threshold_generator(
        0.2, 0.2, 1, 300, allow_unlimited=False
    ),
    "stats_log_interval_sec": threshold_generator(0.2, 0.2, 0, 60),
    # Must be positive when set, left unset it is derived from the disk size
    "weight": lambda: random.choice([0.5, 1, 4]),
}

distributed_cache_client_properties = {
    # Lets queries override the client id with the `distributed_cache_client_id` setting
    "ci_mode": true_false_lambda,
    # `RegistrySettings::validate` rejects 0
    "client_weight": lambda: random.randint(1, 10),
    "connection_pool_size": threshold_generator(0.2, 0.2, 1, 10000, 14),
    "connection_pool_size_per_server": threshold_generator(0.2, 0.2, 1, 1000, 10),
    "connection_pool_ttl_sec": threshold_generator(0.2, 0.2, 0, 60),
    # Skips the availability zone detection
    "local": true_false_lambda,
    # Non-zero, and large enough for a protocol packet
    "max_packet_size": lambda: random.choice(
        [1024 * 1024, 16 * 1024 * 1024, 128 * 1024 * 1024]
    ),
    "max_virtual_nodes_per_server_hard_limit": threshold_generator(
        0.2, 0.2, 1, 10000, allow_unlimited=False
    ),
    "registry_watch_wait_timeout_milliseconds": threshold_generator(
        0.2, 0.2, 100, 10000
    ),
    "tcp_no_delay": true_false_lambda,
    "temporary_data_committed_mode": true_false_lambda,
    "virtual_nodes_per_reference_space": threshold_generator(
        0.2, 0.2, 1, 1000, allow_unlimited=False
    ),
    "virtual_nodes_reference_space_bytes": lambda: random.choice(
        [1024 * 1024 * 1024, 100 * 1024 * 1024 * 1024, 1024 * 1024 * 1024 * 1024]
    ),
}

# Server settings at the root, used when temporary data goes to the distributed cache.
# The TTL, renewal and retry delay are drawn together, see `add_distributed_cache_server_settings`.
distributed_cache_root_properties = {
    "distributed_cache_temporary_data_cleanup_period_milliseconds": threshold_generator(
        0.2, 0.2, 1, 5000, allow_unlimited=False
    ),
    "distributed_cache_temporary_data_confirmation_retry_delay_milliseconds": threshold_generator(
        0.2, 0.2, 0, 1000, allow_unlimited=False
    ),
    "distributed_cache_temporary_data_control_hello_timeout_milliseconds": threshold_generator(
        0.2, 0.2, 100, 5000, allow_unlimited=False
    ),
    "distributed_cache_temporary_data_max_bytes_per_server": threshold_generator(
        0.2, 0.2, 1024 * 1024, 10 * 1024 * 1024 * 1024
    ),
    "distributed_cache_temporary_data_max_connections_bypassing_pool": threshold_generator(
        0.2, 0.2, 0, 5000
    ),
    "distributed_cache_temporary_data_max_control_batch_ids": threshold_generator(
        0.2, 0.2, 1, 2048, allow_unlimited=False
    ),
    "distributed_cache_temporary_data_max_files_per_server": threshold_generator(
        0.2, 0.2, 1, 100000
    ),
    "distributed_cache_temporary_data_pool_behaviour_on_limit": lambda: random.choice(
        ["wait", "allocate_bypassing_pool"]
    ),
    "distributed_cache_warmer_max_bytes_in_queue": threshold_generator(
        0.2, 0.2, 0, 1024 * 1024 * 1024
    ),
    # `NonZeroUInt64`
    "distributed_cache_warmer_max_file_segment_size": threshold_generator(
        0.2, 0.2, 1024 * 1024, 64 * 1024 * 1024, allow_unlimited=False
    ),
    "distributed_cache_warmer_max_segments_in_queue": threshold_generator(
        0.2, 0.2, 0, 100000
    ),
    "distributed_cache_write_pool_size": no_zero_threads_lambda,
}


def add_distributed_cache_server_settings(root: ET.Element):
    if random.randint(1, 100) <= 70:
        apply_properties_recursively(root, distributed_cache_root_properties)
    if random.randint(1, 100) <= 50:
        # The server refuses to start unless renewal * 1000 + retry delay < TTL * 1000, and a
        # missing one would take its default, so all three are set
        ttl_seconds = random.randint(10, 3600)
        # Leaves room for a renewal of at least 1s
        retry_delay_ms = random.randint(1, min(30000, (ttl_seconds - 1) * 1000 - 1))
        max_renewal = (ttl_seconds * 1000 - retry_delay_ms - 1) // 1000
        for name, value in (
            ("ttl_seconds", ttl_seconds),
            ("renewal_period_seconds", random.randint(1, max_renewal)),
            ("background_retry_delay_milliseconds", retry_delay_ms),
        ):
            ET.SubElement(root, f"distributed_cache_temporary_data_{name}").text = str(value)


def generate_distributed_cache_config(args, node: int) -> tuple[str, int]:
    """The distributed cache of one node running the private binary: the cache servers it hosts and its client.

    The servers listen on the loopback, the address they also publish in Keeper, so each node has its own
    registry path, and its client only finds the servers of the same node. Returns the path and the number of servers.
    """
    root = ET.Element("clickhouse")
    keeper_path = f"/distributed_cache/dolor_node{node}/"

    def add_keeper(parent: ET.Element):
        # All the Keeper nodes, as dolor restarts some of them
        keeper_xml = ET.SubElement(parent, "zookeeper")
        for i in range(1, 4):
            node_xml = ET.SubElement(keeper_xml, "node", attrib={"index": str(i)})
            ET.SubElement(node_xml, "host").text = f"zoo{i}"
            ET.SubElement(node_xml, "port").text = "2181"
        ET.SubElement(keeper_xml, "session_timeout_ms").text = str(
            random.choice([5000, 15000, 30000])
        )
        if random.randint(1, 100) <= 70:
            apply_properties_recursively(keeper_xml, zookeeper_client_properties)
        add_zookeeper_fallback_session_lifetime(keeper_xml)

    nservers = random.randint(1, 2)
    for i in range(nservers):
        server_xml = ET.SubElement(root, "distributed_cache_server")
        ET.SubElement(server_xml, "tcp_port").text = str(10001 + i)
        ET.SubElement(server_xml, "path").text = (
            f"/var/lib/clickhouse/clickhouse-distributed-cache-{i}/"
        )
        ET.SubElement(server_xml, "zookeeper_path").text = keeper_path
        add_keeper(server_xml)
        cache_xml = ET.SubElement(server_xml, "cache")
        ET.SubElement(cache_xml, "max_size").text = random.choice(
            ["1Mi", "16Mi", "64Mi", "512Mi", "1Gi", "10Gi"]
        )
        ET.SubElement(cache_xml, "path").text = f"cache{i}/"
        # In sanitizer builds the check walks the whole cache under its locks long enough to time out the clients
        ET.SubElement(cache_xml, "check_cache_probability").text = "0"
        if random.randint(1, 100) <= 70:
            apply_properties_recursively(cache_xml, cache_storage_properties)
        # `DistributedCacheServerInstance` rejects a set `cache_policy` other than the overcommit ones
        cache_policy = cache_xml.find("cache_policy")
        if cache_policy is not None and cache_policy.text in ("LRU", "SLRU"):
            cache_policy.text = f"{cache_policy.text}_OVERCOMMIT"
        # Without `cache_policy`, `DistributedCacheServerInstance` forces `LRU_OVERCOMMIT` after `validate`
        normalize_cache_properties(cache_xml, forced_policy="LRU_OVERCOMMIT")
        if random.randint(1, 100) <= 70:
            apply_properties_recursively(
                server_xml, distributed_cache_server_properties
            )
        # Always set: the default of 300s is past the window `dolor.py` waits before force killing
        ET.SubElement(server_xml, "graceful_shutdown_timeout_sec").text = str(
            random.randint(0, SERVER_STOP_WAIT_SECONDS - 10)
        )

    client_xml = ET.SubElement(root, "distributed_cache_client")
    add_keeper(client_xml)
    ET.SubElement(client_xml, "keeper_path").text = keeper_path
    ET.SubElement(client_xml, "client_id").text = f"dolor_node{node}"
    if random.randint(1, 100) <= 70:
        apply_properties_recursively(client_xml, distributed_cache_client_properties)
    # `RegistrySettings::validate` rejects a total pool smaller than the per-server one (default 10000)
    pool_size = client_xml.find("connection_pool_size")
    per_server = client_xml.find("connection_pool_size_per_server")
    per_server_value = int(per_server.text) if per_server is not None else 10000
    if pool_size is not None and int(pool_size.text) < per_server_value:
        pool_size.text = str(per_server_value)
    # It also rejects `server_backoff_min_ms` > `server_backoff_max_ms`, so both are drawn ordered
    if random.randint(1, 100) <= 30:
        backoff_min = random.randint(0, 1000)
        ET.SubElement(client_xml, "server_backoff_min_ms").text = str(backoff_min)
        ET.SubElement(client_xml, "server_backoff_max_ms").text = str(
            backoff_min + random.randint(0, 10000)
        )
    add_distributed_cache_server_settings(root)

    # Object storage disks use the cache unless their `enable_distributed_cache` is 0
    for setting in (
        "enable_read_through_distributed_cache",
        "enable_write_through_distributed_cache",
    ):
        ET.SubElement(root, setting).text = (
            "1" if random.randint(1, 100) <= 90 else "0"
        )
    if random.randint(1, 100) <= 50:
        # Temporary data is kept in one cache only
        ET.SubElement(root, "temporary_data_in_cache", attrib={"remove": "remove"})
        ET.SubElement(root, "temporary_data_in_distributed_cache").text = "1"

    if random.randint(1, 100) <= 50:
        # Servers and client not in `local` mode take the zone from here, otherwise it is empty
        ET.SubElement(ET.SubElement(root, "placement"), "availability_zone").text = (
            random.choice(["az-a", "az-b"])
        )

    tree = ET.ElementTree(root)
    ET.indent(tree, space="    ", level=0)
    # Merged after the other configs, so it wins over the generated server settings
    config_path = f"{args.tmp_files_dir}/zz_distributed_cache_node{node}.xml"
    tree.write(config_path, encoding="utf-8", xml_declaration=True)
    return config_path, nservers


def generate_streaming_named_collections(args, cluster) -> typing.Optional[str]:
    """A server config with the named collection of each enabled broker, None without brokers."""
    collections = {}
    if args.with_kafka:
        collections["kafka"] = {
            "kafka_broker_list": f"{cluster.kafka_host}:{KAFKA_INTERNAL_PORT}"
        }
    if args.with_nats:
        collections["nats"] = {
            "nats_url": f"{cluster.nats_host}:{NATS_INTERNAL_PORT}",
            "nats_username": nats_user,
            "nats_password": nats_pass,
        }
    if args.with_rabbitmq:
        collections["rabbitmq"] = {
            "rabbitmq_host_port": f"{cluster.rabbitmq_host}:{RABBITMQ_INTERNAL_PORT}",
            "rabbitmq_username": RABBITMQ_USER,
            "rabbitmq_password": RABBITMQ_PASSWORD,
        }
    if not collections:
        return None
    root = ET.Element("clickhouse")
    named_collections = ET.SubElement(root, "named_collections")
    for engine, keys in collections.items():
        collection = ET.SubElement(named_collections, STREAMING_NAMED_COLLECTIONS[engine])
        for key, value in keys.items():
            ET.SubElement(collection, key).text = value
    tree = ET.ElementTree(root)
    ET.indent(tree, space="    ", level=0)
    config_path = f"{args.tmp_files_dir}/streaming_named_collections.xml"
    tree.write(config_path, encoding="utf-8", xml_declaration=True)
    return config_path


def modify_user_settings(
    args, input_config_path: str, cluster_names: list[str]
) -> tuple[bool, str]:
    modified = False

    # Parse the existing XML file
    tree = ET.parse(input_config_path)
    root = tree.getroot()
    if root.tag != "clickhouse":
        raise Exception("<clickhouse> element not found")

    if cluster_names:
        modified = True
        profiles_xml = root.find("profiles")
        if profiles_xml is None:
            profiles_xml = ET.SubElement(root, "profiles")
        default_xml = profiles_xml.find("default")
        if default_xml is None:
            default_xml = ET.SubElement(profiles_xml, "default")
        cluster_for_parallel_replicas_xml = default_xml.find(
            "cluster_for_parallel_replicas"
        )
        if cluster_for_parallel_replicas_xml is None:
            cluster_for_parallel_replicas_xml = ET.SubElement(
                default_xml, "cluster_for_parallel_replicas"
            )
        # Keep a cluster the caller already pinned (`lacasadeldolor_job.py` sets
        # `allnodes`), only pick one when it is missing or names a dropped cluster.
        if (cluster_for_parallel_replicas_xml.text or "").strip() not in cluster_names:
            cluster_for_parallel_replicas_xml.text = random.choice(cluster_names)

    # Allocation failures inside merges and mutations, whose thread groups take the `background` profile, built
    # only at startup. Without that profile they use the default one, so a new profile inherits it.
    if random.randint(1, 3) == 1:
        modified = True
        profiles_xml = root.find("profiles")
        if profiles_xml is None:
            profiles_xml = ET.SubElement(root, "profiles")
        background_xml = profiles_xml.find("background")
        if background_xml is None:
            background_xml = ET.SubElement(profiles_xml, "background")
            ET.SubElement(background_xml, "profile").text = "default"
        fault_xml = background_xml.find("memory_tracker_fault_probability")
        if fault_xml is None:
            fault_xml = ET.SubElement(
                background_xml, "memory_tracker_fault_probability"
            )
        fault_xml.text = "0.001"

    if modified:
        ET.indent(tree, space="    ", level=0)  # indent tree
        temp_path = None
        # Create a temporary file
        with tempfile.NamedTemporaryFile(
            dir=args.tmp_files_dir, prefix="user_", suffix=".xml", delete=False
        ) as temp_file:
            temp_path = temp_file.name
            # Write the modified XML to the temporary file
            tree.write(temp_path, encoding="utf-8", xml_declaration=True)
        return True, temp_path
    return False, input_config_path


KEEPER_PROPERTIES_TEMPLATE = """
<clickhouse>
    <listen_try>true</listen_try>
    <listen_host>::</listen_host>
    <listen_host>0.0.0.0</listen_host>

    <logger>
        <level>trace</level>
        <log>/var/log/clickhouse-keeper/clickhouse-keeper.log</log>
        <errorlog>/var/log/clickhouse-keeper/clickhouse-keeper.err.log</errorlog>
    </logger>

    <placement>
        <use_imds>0</use_imds>
        <availability_zone>az-zoo{id}</availability_zone>
    </placement>

    <keeper_server>
        <tcp_port>2181</tcp_port>
        <server_id>{id}</server_id>

        <raft_configuration>
            <server>
                <id>1</id>
                <hostname>zoo1</hostname>
                <port>9444</port>
            </server>
            <server>
                <id>2</id>
                <hostname>zoo2</hostname>
                <port>9444</port>
            </server>
            <server>
                <id>3</id>
                <hostname>zoo3</hostname>
                <port>9444</port>
            </server>
        </raft_configuration>
    </keeper_server>
</clickhouse>
"""

keeper_settings = {
    "cleanup_old_and_ignore_new_acl": true_false_lambda,
    "coordination_settings": {
        "async_replication": true_false_lambda,
        "auto_forwarding": true_false_lambda,
        "block_cache_size": threshold_generator(0.2, 0.2, 0, 256 * 1024 * 1024),
        "block_cache_size_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
        "changelog_prefill_next_file": true_false_lambda,
        "check_node_acl_on_remove": true_false_lambda,
        "commit_logs_cache_entry_count_threshold": threshold_generator(
            0.2, 0.2, 0, 100000, 17
        ),
        "commit_logs_cache_size_threshold": threshold_generator(
            0.2, 0.2, 0, 1000 * 1024 * 1024
        ),
        "commit_profiler_real_time_period_ns": threshold_generator(
            0.2, 0.2, 0, 1000000000, allow_unlimited=False
        ),
        # The keeper LSM storage. Floors keep it from flushing and merging non-stop
        "committed_memtable_size": threshold_generator(
            0.2, 0.2, 4 * 1024 * 1024, 256 * 1024 * 1024, 28
        ),
        "compress_logs": true_false_lambda,
        "compress_snapshots_with_zstd_format": true_false_lambda,
        "configuration_change_timeout_ms": threshold_generator(
            0.2, 0.2, 0, 3600000, allow_unlimited=False
        ),
        "configuration_change_tries_count": threshold_generator(0.2, 0.2, 0, 40),
        "dead_session_check_period_ms": threshold_generator(
            0.2, 0.2, 100, 5000, allow_unlimited=False
        ),
        "disk_move_retries_during_init": threshold_generator(0.2, 0.2, 0, 200),
        "disk_move_retries_wait_ms": threshold_generator(
            0.2, 0.2, 0, 5000, allow_unlimited=False
        ),
        "dispatch_busy_wait_long_sleep_us": threshold_generator(
            0.2, 0.2, 0, 100000, allow_unlimited=False
        ),
        "dispatch_busy_wait_sleep_us": threshold_generator(
            0.2, 0.2, 0, 10000, allow_unlimited=False
        ),
        "file_block_group_compressed_size": threshold_generator(
            0.2, 0.2, 4096, 4 * 1024 * 1024, 23
        ),
        "file_block_size": threshold_generator(0.2, 0.2, 4096, 262144, 18),
        "flush_threads": threshold_generator(0.2, 0.2, 1, 8, 3),
        "force_sync": true_false_lambda,
        "fresh_log_gap": threshold_generator(0.2, 0.2, 0, 200),
        "heart_beat_interval_ms": threshold_generator(
            0.2, 0.2, 100, 1500, allow_unlimited=False
        ),
        "latest_logs_cache_entry_count_threshold": threshold_generator(
            0.2, 0.2, 0, 200000, 18
        ),
        "latest_logs_cache_size_threshold": threshold_generator(
            0.2, 0.2, 0, 2 * 1024 * 1024 * 1024
        ),
        "leadership_expiry_ms": threshold_generator(
            0.2, 0.2, 0, 1999, allow_unlimited=False
        ),
        "list_watch_on_child_data_change": true_false_lambda,
        "log_file_overallocate_size": threshold_generator(
            0.2, 0.2, 0, 100 * 1024 * 1024
        ),
        "log_readahead_chunk_size": threshold_generator(0.2, 0.2, 1, 64),
        "log_readahead_commit_window_bytes": threshold_generator(
            0.2, 0.2, 0, 1000 * 1024 * 1024
        ),
        "log_readahead_enabled": true_false_lambda,
        # NonZeroUInt64. A non-zero `log_readahead_pool_threads` below the peer reader
        # count is raised in `modify_keeper_settings`, Changelog rejects it otherwise
        "log_readahead_eviction_timeout_ms": threshold_generator(
            0.2, 0.2, 1000, 60000, allow_unlimited=False
        ),
        "log_readahead_max_peer_readers": threshold_generator(0.2, 0.2, 1, 8, 3),
        "log_readahead_pool_threads": threads_lambda,
        "log_readahead_serve_wait_timeout_ms": threshold_generator(
            0.2, 0.2, 1, 1000, allow_unlimited=False
        ),
        "log_readahead_window_bytes": threshold_generator(
            0.2, 0.2, 1, 64 * 1024 * 1024
        ),
        "log_slow_connection_operation_threshold_ms": threshold_generator(
            0.2, 0.2, 0, 10000, allow_unlimited=False
        ),
        "log_slow_cpu_threshold_ms": threshold_generator(
            0.2, 0.2, 0, 5000, allow_unlimited=False
        ),
        "log_slow_total_threshold_ms": threshold_generator(
            0.2, 0.2, 0, 30000, allow_unlimited=False
        ),
        "log_startup_read_buffer_size": threshold_generator(
            0.2, 0.2, 1, 64 * 1024 * 1024, 27
        ),
        "log_startup_read_max_streams": threads_lambda,
        # Always above the upper bound of min_files_to_merge
        "max_files_to_merge": threshold_generator(0.2, 0.2, 20, 100, 7),
        "max_flush_batch_size": threshold_generator(0.2, 0.2, 0, 2000),
        "max_in_flight_request_batches": threshold_generator(0.2, 0.2, 1, 100),
        "max_log_file_size": threshold_generator(0.2, 0.2, 0, 100 * 1024 * 1024),
        "max_read_batch_bytes_size": threshold_generator(
            0.2, 0.2, 0, 100 * 1024 * 1024
        ),
        "max_read_batch_size": threshold_generator(0.2, 0.2, 0, 1000000),
        "max_request_queue_bytes_size": threshold_generator(
            0.2, 0.2, 0, 100 * 1024 * 1024
        ),
        "max_request_queue_size": threshold_generator(0.2, 0.2, 0, 100000),
        "max_request_size": threshold_generator(0.2, 0.2, 0, 10 * 1024 * 1024),
        "max_requests_append_bytes_size": threshold_generator(
            0.2, 0.2, 0, 10 * 1024 * 1024
        ),
        "max_requests_append_size": threshold_generator(0.2, 0.2, 1, 200),
        "max_requests_batch_bytes_size": threshold_generator(
            0.2, 0.2, 0, 10 * 1024 * 1024
        ),
        "max_requests_batch_size": threshold_generator(0.2, 0.2, 1, 100),
        "max_requests_quick_batch_size": threshold_generator(0.2, 0.2, 0, 200),
        "max_response_queue_bytes_size": threshold_generator(
            0.2, 0.2, 0, 100 * 1024 * 1024
        ),
        "max_size_ratio": threshold_generator(0.2, 0.2, 0.1, 0.95),
        "memtable_block_size": threshold_generator(0.2, 0.2, 4096, 262144, 18),
        "merge_threads": threshold_generator(0.2, 0.2, 1, 8, 3),
        "min_files_to_merge": threshold_generator(0.2, 0.2, 2, 10, 4),
        "min_request_size_for_cache": threshold_generator(0.2, 0.2, 0, 100 * 1024),
        # Must stay under `session_timeout_ms`, the max of the same pair, pinned to 15000
        # (60000 under sanitizers) below - which only holds without the `2**bits - 1` draw.
        "min_session_timeout_ms": threshold_generator(
            0.2, 0.2, 1000, 10000, allow_unlimited=False
        ),
        "min_time_between_fsyncs_ms": threshold_generator(
            0.2, 0.2, 0, 100, allow_unlimited=False
        ),
        "nuraft_append_entries_backward_probe_throttle_threshold": threshold_generator(
            0.2, 0.2, 0, 128
        ),
        "nuraft_max_bytes_in_flight_in_stream": threshold_generator(
            0.2, 0.2, 0, 256 * 1024 * 1024
        ),
        "nuraft_max_log_gap_in_stream": threshold_generator(0.2, 0.2, 0, 1024),
        "nuraft_max_uncommitted_log_entries": threshold_generator(0.2, 0.2, 0, 1000000),
        "nuraft_snapshot_sync_ctx_timeout_ms": threshold_generator(
            0.2, 0.2, 0, 60000, allow_unlimited=False
        ),
        "nuraft_streaming_mode": true_false_lambda,
        # Keeper refuses to start above 256
        "nuraft_thread_pool_size": lambda: random.choice([0, 2, 4, 8, 16, 32]),
        "nuraft_use_bg_thread_for_snapshot_io": true_false_lambda,
        "optimize_read_order": true_false_lambda,
        "parallel_read_chunk_size": threshold_generator(0.2, 0.2, 1, 1024),
        "parallel_read_min_batch": threshold_generator(0.2, 0.2, 0, 4096),
        "parallel_read_threads": threshold_generator(0.2, 0.2, 0, 64),
        "quorum_reads": true_false_lambda,
        "raft_limits_reconnect_limit": threshold_generator(0.2, 0.2, 0, 100),
        "raft_limits_response_limit": threshold_generator(0.2, 0.2, 0, 40),
        "reserved_log_items": threshold_generator(0.2, 0.2, 0, 100000),
        "rotate_log_storage_interval": threshold_generator(0.2, 0.2, 1, 100000),
        "session_shutdown_timeout": threshold_generator(
            0.2, 0.2, 5000, 30000, allow_unlimited=False
        ),
        "shutdown_timeout": threshold_generator(
            0.2, 0.2, 3000, 30000, allow_unlimited=False
        ),
        "sleep_before_leader_change_ms": threshold_generator(
            0.2, 0.2, 1000, 30000, allow_unlimited=False
        ),
        "slow_member_backpressure_max_uncommitted_log_entries": threshold_generator(
            0.2, 0.2, 0, 100000
        ),
        "slow_member_backpressure_no_progress_timeout_ms": threshold_generator(
            0.2, 0.2, 0, 600000, allow_unlimited=False
        ),
        "snapshot_distance": threshold_generator(0.2, 0.2, 0, 100000),
        # Keeper refuses to start above 64 chunks or 256 threads, or with 1 to 999 nodes
        "snapshot_load_read_ahead_chunks": threshold_generator(
            0.2, 0.2, 0, 8, allow_unlimited=False
        ),
        "snapshot_load_threads": threshold_generator(
            0.2, 0.2, 0, 16, allow_unlimited=False
        ),
        "snapshot_nodes_per_chunk": lambda: random.choice(
            [0, 1000, 5000, 20000, 100000]
        ),
        "snapshot_transfer_chunk_size": threshold_generator(
            0.2, 0.2, 0, 16 * 1024 * 1024, allow_unlimited=False
        ),
        # Needs a nonzero `snapshot_transfer_chunk_size`, `modify_keeper_settings` ensures it
        "snapshot_transfer_remote_disk_streaming": true_false_lambda,
        # Used with `compress_snapshots_with_zstd_format`; negative levels are the fast ones
        "snapshot_zstd_compression_level": lambda: random.choice(
            [-5, -1, 1, 3, 9, 19, 22]
        ),
        # Used with `compress_snapshots_with_zstd_format` and `snapshot_nodes_per_chunk`; 0 is the window of the level
        "snapshot_zstd_window_log": lambda: random.choice([0, 10, 19, 21, 23, 25, 27]),
        "snapshots_to_keep": threshold_generator(0.2, 0.2, 0, 5),
        "sorted_file_uncompressed_size": threshold_generator(
            0.2, 0.2, 4 * 1024 * 1024, 128 * 1024 * 1024, 27
        ),
        "sorted_runs_soft_limit": threshold_generator(0.2, 0.2, 4, 200, 8),
        "stale_log_gap": threshold_generator(0.2, 0.2, 0, 10000),
        "startup_timeout": threshold_generator(
            0.2, 0.2, 1000, 600000, allow_unlimited=False
        ),
        "stream_in_flight_drain_timeout_ms": threshold_generator(
            0.2, 0.2, 0, 10000, allow_unlimited=False
        ),
        "stream_suspect_retry_delay_ms": threshold_generator(
            0.2, 0.2, 0, 5000, allow_unlimited=False
        ),
        "container_gc_batch_size": threshold_generator(0.2, 0.2, 1, 4096),
        "container_gc_max_never_used_interval_ms": threshold_generator(
            0.2, 0.2, 0, 60000, allow_unlimited=False
        ),
        "container_gc_period_ms": threshold_generator(
            0.2, 0.2, 1, 60000, allow_unlimited=False
        ),
        "ttl_gc_batch_size": threshold_generator(0.2, 0.2, 1, 4096),
        "ttl_gc_period_ms": threshold_generator(
            0.2, 0.2, 1, 10000, allow_unlimited=False
        ),
        "uncommitted_memtable_size": threshold_generator(
            0.2, 0.2, 1024 * 1024, 64 * 1024 * 1024, 26
        ),
        "unflushed_memtables_soft_limit": threshold_generator(0.2, 0.2, 1, 16, 4),
        "storage_memory_only": true_false_lambda,
        "use_lsmt_storage": true_false_lambda,
        "use_xid_64": true_false_lambda,
        "write_snapshot_version": lambda: random.choice([6, 7, 8, 9]),
        "write_throttling_factor": threshold_generator(0.2, 0.2, 1.0, 64.0),
        # Always above the upper bound of the min delay below
        "write_throttling_max_delay_us": threshold_generator(
            0.2, 0.2, 100000, 5000000, allow_unlimited=False
        ),
        "write_throttling_min_delay_us": threshold_generator(
            0.2, 0.2, 1000, 10000, allow_unlimited=False
        ),
    },
    "create_snapshot_on_exit": true_false_lambda,
    "digest_enabled": true_false_lambda,
    "digest_enabled_on_commit": true_false_lambda,
    "enable_reconfiguration": true_false_lambda,
    "feature_flags": {
        "check_not_exists": true_false_lambda,
        "check_stat": true_false_lambda,
        "create_container": true_false_lambda,
        "create_if_not_exists": true_false_lambda,
        "create_ttl": true_false_lambda,
        "create_with_stats": true_false_lambda,
        "filtered_list": true_false_lambda,
        "get_children_recursive": true_false_lambda,
        "list_with_stat_and_data": true_false_lambda,
        "multi_read": true_false_lambda,
        "multi_watches": true_false_lambda,
        "persistent_watches": true_false_lambda,
        "remove_recursive": true_false_lambda,
        "try_remove": true_false_lambda,
    },
    "force_recovery": true_false_lambda,
    # Dolor restarts the keepers, so a short socket timeout is a real target. Not lower
    # than 5s, or the sessions expire faster than any table can make progress
    "socket_receive_timeout_sec": threshold_generator(
        0.2, 0.2, 5, 300, allow_unlimited=False
    ),
    "socket_send_timeout_sec": threshold_generator(
        0.2, 0.2, 5, 300, allow_unlimited=False
    ),
    "hostname_checks_enabled": true_false_lambda,
    "max_memory_usage_soft_limit": threshold_generator(0.2, 0.2, 0, 1000),
    "max_memory_usage_soft_limit_ratio": threshold_generator(0.2, 0.2, 0.0, 1.0),
    "remove_orphaned_nodes_on_startup": true_false_lambda,
    "upload_snapshot_on_exit": true_false_lambda,
    **rocksdb_properties,
}


def modify_keeper_settings(args, is_private_binary: bool) -> list[str]:
    result_configs = []
    selected_settings = {}

    if random.randint(1, 100) <= args.keeper_settings_prob:
        selected_settings = sample_from_dict(
            keeper_settings, random.randint(0, len(keeper_settings))
        )

    for i in range(1, 4):
        tree = ET.ElementTree(ET.fromstring(KEEPER_PROPERTIES_TEMPLATE.format(id=i)))
        keeper_server_xml: ET.Element | None = tree.find("keeper_server")

        if keeper_server_xml is not None and len(selected_settings.items()) > 0:
            for setting, next_child in selected_settings.items():
                new_element = ET.SubElement(keeper_server_xml, setting)
                if isinstance(next_child, dict):
                    apply_properties_recursively(new_element, next_child, 0)
                elif isinstance(next_child, PropertiesGroup):
                    raise Exception("Can't use Properties Group here")
                else:
                    new_element.text = str(next_child())

        # Set default coordination settings
        coordination_settings_xml = keeper_server_xml.find("coordination_settings")
        if coordination_settings_xml is None:
            coordination_settings_xml = ET.SubElement(
                keeper_server_xml, "coordination_settings"
            )
        operation_timeout_ms_xml = ET.SubElement(
            coordination_settings_xml, "operation_timeout_ms"
        )
        operation_timeout_ms_xml.text = "10000"
        session_timeout_ms_xml = ET.SubElement(
            coordination_settings_xml, "session_timeout_ms"
        )
        session_timeout_ms_xml.text = (
            "60000" if os.environ.get("CLICKHOUSE_IS_SANITIZED") == "1" else "15000"
        )
        raft_logs_level_xml = ET.SubElement(
            coordination_settings_xml, "raft_logs_level"
        )
        raft_logs_level_xml.text = "trace"
        election_timeout_lower_bound_ms_xml = ET.SubElement(
            coordination_settings_xml, "election_timeout_lower_bound_ms"
        )
        election_timeout_lower_bound_ms_xml.text = "2000"
        election_timeout_upper_bound_ms_xml = ET.SubElement(
            coordination_settings_xml, "election_timeout_upper_bound_ms"
        )
        election_timeout_upper_bound_ms_xml.text = "4000"

        # Multi read is required for private binary, and `SharedDatabaseCatalog` refuses to start
        # without the other three
        if is_private_binary:
            feature_flags_xml = keeper_server_xml.find("feature_flags")
            if feature_flags_xml is None:
                feature_flags_xml = ET.SubElement(keeper_server_xml, "feature_flags")
            required_flags = ["multi_read"]
            if args.add_shared_catalog:
                required_flags += ["filtered_list", "list_with_stat_and_data", "check_stat"]
            for flag in required_flags:
                flag_xml = feature_flags_xml.find(flag)
                if flag_xml is None:
                    flag_xml = ET.SubElement(feature_flags_xml, flag)
                flag_xml.text = "1"

        # The `create_ttl` feature flag requires `write_snapshot_version` >= 8 and
        # `create_container` requires >= 9, otherwise the server refuses to start
        feature_flags_xml = keeper_server_xml.find("feature_flags")
        min_snapshot_version = 0
        if feature_flags_xml is not None:
            if feature_flags_xml.findtext("create_ttl") == "1":
                min_snapshot_version = 8
            if feature_flags_xml.findtext("create_container") == "1":
                min_snapshot_version = 9
        if min_snapshot_version > 0:
            write_snapshot_version_xml = coordination_settings_xml.find(
                "write_snapshot_version"
            )
            if write_snapshot_version_xml is None:
                write_snapshot_version_xml = ET.SubElement(
                    coordination_settings_xml, "write_snapshot_version"
                )
            if (
                write_snapshot_version_xml.text is None
                or int(write_snapshot_version_xml.text) < min_snapshot_version
            ):
                write_snapshot_version_xml.text = str(min_snapshot_version)

        # A non-zero `log_readahead_pool_threads` must be >= `log_readahead_max_peer_readers`
        # (default 8), even with read-ahead disabled, otherwise Keeper refuses to start
        pool_threads_xml = coordination_settings_xml.find("log_readahead_pool_threads")
        if pool_threads_xml is not None and int(pool_threads_xml.text) != 0:
            max_peer_readers = int(
                coordination_settings_xml.findtext(
                    "log_readahead_max_peer_readers", "8"
                )
            )
            if int(pool_threads_xml.text) < max_peer_readers:
                pool_threads_xml.text = str(max_peer_readers)

        # `snapshot_transfer_remote_disk_streaming` requires a nonzero `snapshot_transfer_chunk_size`
        # (default 0), otherwise Keeper refuses to start. A chunk size is drawn so streaming stays covered.
        if coordination_settings_xml.findtext("snapshot_transfer_remote_disk_streaming") in ("1", "true"):
            chunk_size_xml = coordination_settings_xml.find("snapshot_transfer_chunk_size")
            if chunk_size_xml is None:
                chunk_size_xml = ET.SubElement(
                    coordination_settings_xml, "snapshot_transfer_chunk_size"
                )
            if int(chunk_size_xml.text or "0") == 0:
                chunk_size_xml.text = str(random.randint(1, 16 * 1024 * 1024))

        ET.indent(tree, space="    ", level=0)
        with tempfile.NamedTemporaryFile(
            dir=args.tmp_files_dir, prefix="keeper_", suffix=".xml", delete=False
        ) as temp_file:
            result_configs.append(temp_file.name)
            tree.write(temp_file.name, encoding="utf-8", xml_declaration=True)
    return result_configs
