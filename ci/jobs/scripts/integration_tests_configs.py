import dataclasses
import re
import traceback
from pathlib import Path

from ci.jobs.scripts.cidb_cluster import CIDBCluster
from ci.praktika.info import Info


@dataclasses.dataclass
class TC:
    prefix: str
    is_sequential: bool  # sequential in every integration job
    comment: str
    # Sequential only under the flaky check's `--dist=each` schedule; parallel elsewhere.
    # Set for modules that start one cluster per xdist worker under `--dist=each` and then
    # contend on host memory or a fixed host port.
    dist_each_sequential: bool = False


# Tests that are too slow to run under LLVM coverage instrumentation.
# They either timeout (900s per-test or 7200s session) or cause ClickHouse
# to get stuck during shutdown while writing .profraw coverage data.
LLVM_COVERAGE_SKIP_PREFIXES = [
    "test_storage_s3_queue/test_6.py",
    "test_storage_s3_queue/test_7.py",
    "test_named_collections_encrypted2/",
    "test_multiple_disks/",
    # Starts 20 server nodes. Under continuous-mode coverage (%c) every node
    # memory-maps its own ~178 MB profile, and the kernel's writeback of the
    # dirty counter pages saturates the disk: 48 s on a plain coverage build,
    # over 2 h under %c (blew the 7800 s sequential backstop).
    "test_backup_restore_on_cluster/test_huge_concurrent_restore.py",
    # Asserts wall-clock timing of reconnects with a 5.5 s margin. The %c
    # writeback load pushed a 967/967-green test over the margin (9.6 s
    # observed vs 8.5 s allowed).
    "test_distributed_respect_user_timeouts/",
    # 30 GROUP BY queries (15 concurrent) fill a 4 GB container: ~50 s on
    # a release build, 500-900 s under coverage, vs. a 900 s test timeout.
    "test_memory_limit/",
]

# Additionally skipped on the per-test coverage build (`WITH_COVERAGE_DEPTH`).
PER_TEST_COVERAGE_SKIP_PREFIXES = [
    # Keeper of this build uses 295-343 MiB right after start, above the 286 MiB
    # `max_memory_usage_soft_limit` of the test, so it refuses every write and the
    # test times out.
    "test_keeper_memory_soft_limit/",
    # A server of this build loads the coverage map of the whole binary when it exits,
    # which takes it to 1.5 GiB. The container of the test has 1 GiB, so the kernel
    # kills the server and the module gets no coverage.
    "test_tcp_query_body_oversized_read/",
]

TEST_CONFIGS = [
    TC("test_global_overcommit_tracker/", False, "memory overcommit test; isolated to its own ClickHouse instance"),
    TC(
        "test_profile_max_sessions_for_user/",
        False,
        "uses fixed internal ports (gRPC/MySQL/PostgreSQL) within isolated Docker container",
    ),
    TC("test_random_inserts/", False, "standard replicated inserts test; cluster is fully isolated"),
    TC("test_server_overload/", True, "uses taskset to pin ClickHouse to specific CPU cores; sensitive to concurrent CPU load"),
    TC(
        "test_keeper_snapshot_chunked_transfer/",
        False,
        "18-node Keeper+S3 cluster; concurrent --dist=each copies OOM the ASAN runner",
        dist_each_sequential=True,
    ),
    TC("test_storage_kafka/", False, "each cluster has its own Kafka container and Docker network"),
    TC("test_storage_rabbitmq/", False, "each cluster has its own RabbitMQ container; tests use unique exchange/db names"),
    TC("test_storage_kerberized_kafka/", False, "each cluster has its own Kafka container and Docker network"),
    TC(
        "test_backup_restore_on_cluster/test_concurrency.py",
        False,
        "10-node cluster; fully isolated per test module",
    ),
    TC(
        "test_backup_restore_on_cluster/test_huge_concurrent_restore.py",
        True,
        "20-node cluster; under ASan its concurrent startup saturates the host and overloads Keeper (KEEPER_EXCEPTION on ON CLUSTER queries), timing out co-scheduled tests",
    ),
    TC("test_storage_iceberg_no_spark/", False, "minio/azurite per cluster; fully isolated"),
    TC("test_storage_iceberg_with_spark_cache/", False, "package-scoped Spark session; each xdist worker gets its own instance"),
    TC(
        "test_storage_paimon_with_spark/",
        False,
        "package-scoped Spark session; each xdist worker gets its own instance",
        dist_each_sequential=True,
    ),
    TC("test_storage_iceberg_concurrent/", False, "package-scoped Spark session; each xdist worker gets its own instance"),
    TC(
        "test_storage_delta/test_azure_cluster.py",
        True,
        "pins azurite to fixed host port 10000 (emulator mode); concurrent --dist=each workers collide on bind",
    ),
    TC(
        "test_storage_iceberg_interoperability_azure/",
        True,
        "pins azurite to fixed host port 10000 (Spark emulator mode); concurrent --dist=each workers collide on bind",
    ),
    TC(
        "test_storage_delta/test.py",
        False,
        "starts a Spark JVM + multi-node ClickHouse cluster per module fixture",
        dist_each_sequential=True,
    ),
    TC(
        "test_storage_delta/test_cdf.py",
        False,
        "starts a Spark JVM + multi-node ClickHouse cluster per module fixture",
        dist_each_sequential=True,
    ),
    TC(
        "test_storage_delta/test_writes_interop.py",
        False,
        "starts a Spark JVM + multi-node ClickHouse cluster per module fixture",
        dist_each_sequential=True,
    ),
    TC(
        "test_storage_delta/test_writes_table_features.py",
        False,
        "starts a Spark JVM + multi-node ClickHouse cluster per module fixture",
        dist_each_sequential=True,
    ),
    TC(
        "test_storage_delta/test_writes_evolution.py",
        False,
        "starts a Spark JVM + multi-node ClickHouse cluster per module fixture",
        dist_each_sequential=True,
    ),
    TC(
        "test_storage_delta_disks/test.py",
        False,
        "starts a Spark JVM + multi-node ClickHouse cluster per module fixture",
        dist_each_sequential=True,
    ),
]


# A fixed address is on the one subnet of `docker_compose_net.yml`, so the cluster holds the
# host-wide `/tmp/docker_net.lock` from `start` to `shutdown`.
_FIXED_ADDRESS = re.compile(r"(?<![.\w])ipv[46]_address\s*=(?!=)(?!\s*None\b)")


def _module_files(test: str) -> list[Path]:
    selector = Path("./tests/integration") / test.split("::")[0]
    return list(selector.glob("test*.py")) if selector.is_dir() else [selector.with_suffix(".py")]


def holds_docker_net_lock(test: str) -> bool:
    return any(f.is_file() and _FIXED_ADDRESS.search(f.read_text()) for f in _module_files(test))


def force_exclusive_modules_sequential(
    parallel_test_modules: list[str],
    sequential_test_modules: list[str],
    dist_each: bool,
) -> tuple[list[str], list[str]]:
    """Move the modules that must not run concurrently from the parallel to the sequential
    bucket (`-n 1`), preserving order. Called on the flaky and targeted paths.

    Modules holding `/tmp/docker_net.lock` serialize on it and a waiter gives up after 10
    minutes, so only the longest of them stays parallel. Under `--dist=each` every worker runs
    every module, so none of them stays, and `dist_each_sequential` modules move too.
    """
    holders = list(
        dict.fromkeys(
            m.split("::")[0] for m in parallel_test_modules if holds_docker_net_lock(m)
        )
    )
    if holders and not dist_each:
        holders.remove(max(holders, key=lambda f: TEST_DURATIONS.get(f, 0)))
    prefixes = [f"tests/integration/{tc.prefix}" for tc in TEST_CONFIGS if dist_each and tc.dist_each_sequential]
    forced = [
        m
        for m in parallel_test_modules
        if m.split("::")[0] in holders
        or any(f.as_posix().startswith(p) for f in _module_files(m) for p in prefixes)
    ]
    if not forced:
        return parallel_test_modules, sequential_test_modules
    new_parallel = [m for m in parallel_test_modules if m not in forced]
    new_sequential = sequential_test_modules + forced
    return new_parallel, new_sequential


IMAGES_ENV = {
    "clickhouse/dotnet-client": "DOCKER_DOTNET_CLIENT_TAG",
    "clickhouse/integration-helper": "DOCKER_HELPER_TAG",
    "clickhouse/integration-test": "DOCKER_BASE_TAG",
    "clickhouse/kerberos-kdc": "DOCKER_KERBEROS_KDC_TAG",
    "clickhouse/test-mysql80": "DOCKER_TEST_MYSQL80_TAG",
    "clickhouse/test-mysql57": "DOCKER_TEST_MYSQL57_TAG",
    "clickhouse/mysql-golang-client": "DOCKER_MYSQL_GOLANG_CLIENT_TAG",
    "clickhouse/mysql-java-client": "DOCKER_MYSQL_JAVA_CLIENT_TAG",
    "clickhouse/mysql-js-client": "DOCKER_MYSQL_JS_CLIENT_TAG",
    "clickhouse/wasm-builder": "DOCKER_WASM_BUILDER_TAG",
    "clickhouse/arrowflight-server-test": "DOCKER_ARROWFLIGHT_SERVER_TAG",
    "clickhouse/mysql-php-client": "DOCKER_MYSQL_PHP_CLIENT_TAG",
    "clickhouse/nginx-dav": "DOCKER_NGINX_DAV_TAG",
    "clickhouse/postgresql-java-client": "DOCKER_POSTGRESQL_JAVA_CLIENT_TAG",
    "clickhouse/python-bottle": "DOCKER_PYTHON_BOTTLE_TAG",
    "clickhouse/integration-test-with-unity-catalog": "DOCKER_BASE_WITH_UNITY_CATALOG_TAG",
    "clickhouse/integration-test-with-hms": "DOCKER_BASE_WITH_HMS_TAG",
    "clickhouse/mysql_dotnet_client": "DOCKER_MYSQL_DOTNET_CLIENT_TAG",
    "clickhouse/s3-proxy": "DOCKER_S3_PROXY_TAG",
}


# Measured test suite durations, used by get_optimal_test_batch to balance shards by duration.
# Regenerate periodically (it drifts as tests change) with the query below on play.clickhouse.com.
# Suites without an entry get weight 0 and are only round-robin distributed, so keep the floor
# low: the more wall-clock mass the table covers, the better the packer balances. The path filter
# drops functional-test rows that share the integration check name.
"""
WITH per_run_suite AS (
    SELECT
        splitByString('::', test_name)[1] AS test_suite,
        check_start_time,
        sum(test_duration_ms) AS suite_duration_ms
    FROM checks
    WHERE check_name LIKE 'Integration tests (amd_asan_ubsan%'
      AND check_start_time > now() - INTERVAL 14 DAYS
      AND test_duration_ms != 0
      AND head_ref = 'master'
    GROUP BY
        test_suite,
        check_start_time
)

SELECT
    test_suite,
    round(median(suite_duration_ms)) AS dur
FROM per_run_suite
WHERE test_suite != ''
  AND match(test_suite, '^test_[^/]+/.*\\.py$')
GROUP BY test_suite
HAVING dur > 1000
ORDER BY dur DESC, test_suite ASC;
"""

RAW_TEST_DURATIONS = """
test_storage_s3_queue/test_6.py	1451096
test_storage_kafka/test_batch_fast.py	1312936
test_backup_restore_new/test.py	1174196
test_storage_nats/test_nats_core.py	1142854
test_max_bytes_ratio_before_external_order_group_by_for_server/test.py	1031561
test_replicated_database/test.py	1003633
test_backup_restore_s3/test.py	996028
test_database_replicated_settings/test.py	991058
test_keeper_session/test.py	946640
test_storage_delta/test.py	943904
test_storage_rabbitmq/test.py	938329
test_storage_pulsar/test.py	912834
test_storage_nats/test_nats_jet_stream.py	901552
test_multiple_disks/test.py	851994
test_backup_restore_on_cluster/test.py	827738
test_refreshable_mat_view/test.py	808844
test_database_delta/test.py	805207
test_storage_s3/test.py	767792
test_database_iceberg/test.py	767608
test_dictionaries_all_layouts_separate_sources/test_mongo.py	764606
test_storage_s3_queue/test_5.py	749005
test_postgresql_replica_database_engine/test_3.py	714343
test_merge_cancel_s3_read/test.py	706446
test_dictionaries_redis/test.py	703460
test_restore_db_replica/test.py	617683
test_storage_s3_queue/test_0.py	609343
test_refreshable_mat_view_replicated/test.py	596459
test_refreshable_mv/test.py	587595
test_dictionaries_all_layouts_separate_sources/test_cassandra.py	579324
test_storage_azure_blob_storage/test.py	572996
test_storage_mssql/test.py	567017
test_storage_s3_queue/test_2.py	547962
test_storage_kafka/test_system_stop.py	539328
test_ttl_move/test.py	538268
test_http_handlers_config/test.py	537928
test_ai_functions/test.py	534820
test_backup_restore_on_cluster/test_concurrency.py	512168
test_storage_s3_queue/test_system_stop.py	511936
test_distributed_load_balancing/test.py	509164
test_async_load_databases/test.py	492032
test_parallel_replicas_over_distributed/test.py	488778
test_dictionaries_all_layouts_separate_sources/test_clickhouse_remote.py	484850
test_database_glue/test.py	484300
test_dictionaries_all_layouts_separate_sources/test_clickhouse_local.py	483891
test_dictionaries_all_layouts_separate_sources/test_http.py	481012
test_dictionaries_all_layouts_separate_sources/test_mysql.py	480808
test_dictionaries_all_layouts_separate_sources/test_https.py	479569
test_storage_nats/test_system_stop.py	467102
test_storage_kafka/test_multi_consumer_quota.py	464196
test_postgresql_replica_database_engine/test_1.py	461702
test_mask_sensitive_info/test.py	441316
test_storage_s3_queue/test_1.py	438971
test_parallel_replicas_insert_select/test.py	435041
test_filesystem_cache/test.py	430912
test_storage_iceberg_with_spark/test_minmax_pruning.py	420696
test_allow_feature_tier/test.py	416256
test_merge_tree_s3/test.py	403224
test_crash_log/test.py	398958
test_storage_kafka/test_partition_affinity.py	383432
test_distributed_ddl/test.py	375174
test_lost_part_during_startup/test.py	373479
test_prometheus_protocols/test_evaluation.py	372268
test_named_collections/test.py	369292
test_concurrent_ttl_merges/test.py	365700
test_storage_iceberg_with_spark/test_cluster_table_function.py	362109
test_scheduler_io/test.py	359478
test_mysql_database_engine/test.py	356759
test_ttl_replicated/test.py	355422
test_text_index_upgrade/test.py	350137
test_refreshable_mv_state_file/test.py	349076
test_azure_403_handling/test.py	347050
test_executable_table_function/test.py	340775
test_dns_cache/test.py	338949
test_filesystem_split_cache/test.py	325965
test_storage_rabbitmq/test_system_stop.py	317004
test_embedded_ca_certificates/test.py	314896
test_storage_iceberg_schema_evolution/test_evolved_schema_simple.py	310015
test_storage_kafka/test_batch_slow_4.py	306049
test_grant_and_revoke/test_with_table_engine_grant.py	302396
test_drop_is_lock_free/test.py	297814
test_ytsaurus/test_tables.py	295862
test_replicated_merge_tree_replicated_db_ttl/test.py	289853
test_mysql_protocol/test.py	288820
test_postgresql_replica_database_engine/test_2.py	285214
test_distributed_directory_monitor_split_batch_on_failure/test.py	283370
test_named_collections_encrypted2/test.py	283294
test_storage_mysql/test.py	282552
test_lost_part/test.py	282261
test_kafka_bad_messages/test.py	282156
test_row_policy/test.py	279223
test_storage_bigquery/test.py	275975
test_storage_kafka/test_batch_slow_1.py	275034
test_mysql57_database_engine/test.py	274784
test_dictionaries_ddl/test.py	273713
test_create_handler/test.py	272132
test_reload_ca_certificate/test.py	270817
test_storage_iceberg_with_spark/test_writes.py	270486
test_storage_delta/test_writes_interop.py	264604
test_postgresql_database_engine/test.py	263872
test_keeper_raft_event_loop_wedge/test.py	260144
test_backup_restore_new/test_cancel_backup.py	259481
test_storage_hdfs/test.py	256612
test_dictionaries_dependency/test.py	256442
test_prometheus_protocols/test_compliance.py	254972
test_storage_delta/test_writes_table_features.py	254628
test_storage_iceberg_with_spark/test_expire_snapshots.py	253777
test_postpone_failed_tasks/test.py	250720
test_checking_s3_blobs_paranoid/test.py	249756
test_storage_iceberg_with_spark/test_system_iceberg_metadata.py	242439
test_transactions/test.py	241816
test_keeper_snapshot_chunked_transfer/test.py	241250
test_storage_kafka/test_batch_slow_6.py	238638
test_paimon_incremental_read/test.py	236264
test_storage_kafka/test_batch_slow_5.py	235722
test_storage_postgresql/test.py	233557
test_exclude_data_from_backup/test.py	232838
test_cleanup_dir_after_bad_zk_conn/test.py	232098
test_database_unity_v2/test.py	231220
test_implicit_index_upgrade/test.py	229294
test_parallel_replicas_invisible_parts/test.py	229208
test_storage_iceberg_schema_evolution/test_array_evolved_nested.py	229081
test_storage_iceberg_with_spark/test_partition_pruning_with_functions.py	227416
test_corrupted_part_files/test.py	226240
test_dictionaries_all_layouts_separate_sources/test_file.py	226114
test_backward_compatibility/test_convert_ordinary.py	225949
test_storage_s3_queue/test_3.py	225624
test_storage_iceberg_with_spark/test_position_deletes.py	224864
test_backward_compatibility/test_aggregate_function_state.py	224092
test_table_db_num_limit/test.py	221992
test_storage_iceberg_with_spark/test_partition_pruning.py	214339
test_hive_query/test.py	212249
test_insert_distributed_async_send/test.py	209614
test_s3_credentials_hardening/test.py	208743
test_backup_restore_on_cluster/test_cancel_backup.py	207010
test_transposed_metric_log/test.py	206763
test_storage_iceberg_schema_evolution/test_tuple_evolved_simple.py	205618
test_ytsaurus/test_dictionaries.py	204134
test_polymorphic_parts/test.py	200173
test_storage_kafka/test_compression_codec.py	199344
test_postgresql_replica_database_engine/test_0.py	198640
test_storage_s3_queue/test_flush.py	198469
test_replicated_users/test.py	195863
test_refreshable_mv_no_multi_read/test.py	195137
test_scheduler_memory/test.py	190974
test_storage_kafka/test_batch_slow_0.py	190552
test_hedged_requests/test.py	187018
test_backward_compatibility/test_time_series_version_downgrade.py	186286
test_dictionaries_all_layouts_separate_sources/test_mongo_uri.py	183862
test_broken_projections/test.py	180488
test_merge_tree_azure_blob_storage/test.py	179959
test_storage_s3_queue/test_4.py	178392
test_s3_plain_rewritable/test.py	174982
test_keeper_internal_secure/test.py	174890
test_replicated_mutations/test.py	174570
test_storage_mongodb/test.py	172106
test_distributed_frozen_replica/test.py	171846
test_storage_hudi/test.py	170063
test_secure_socket/test.py	169548
test_disk_over_web_server/test.py	168825
test_jbod_balancer/test.py	168467
test_connection_refused_host_info/test.py	165391
test_postgresql_protocol_ch_client/test.py	164413
test_keeper_two_nodes_cluster/test.py	163478
test_dictionaries_all_layouts_separate_sources/test_executable_hashed.py	163377
test_buffer_flush_on_shutdown/test.py	161974
test_shutdown_cancels_merges/test.py	161974
test_system_logs/test_system_logs.py	161900
test_backward_compatibility/test_s3_unknown_key_value_argument.py	161406
test_default_session_user/test.py	161341
test_storage_kerberized_kafka/test.py	160650
test_system_logs_recreate/test.py	156783
test_quorum_inserts/test.py	156627
test_storage_kafka/test_batch_slow_2.py	155778
test_storage_iceberg_with_spark/test_read_in_order.py	155678
test_storage_delta/test_writes_evolution.py	155180
test_manipulate_statistics/test.py	150858
test_backup_restore_keeper_path/test.py	150163
test_delay_merges_after_startup/test.py	150082
test_named_collections_encrypted/test.py	149634
test_zookeeper_lock_acquire_timeout/test.py	149058
test_default_compression_codec/test.py	148747
test_parallel_replicas_all_marks_read/test.py	148070
test_merges_memory_limit/test.py	146281
test_create_union_system_log_tables/test.py	145517
test_merge_tree_hdfs/test.py	145404
test_storage_url/test.py	144994
test_dictionaries_update_and_reload/test.py	144512
test_storage_hdfs_erasure_coding/test.py	143326
test_allowed_url_from_config/test.py	143089
test_database_iceberg_lakekeeper_catalog/test.py	142380
test_replicated_fetches_bandwidth/test.py	141866
test_parallel_replicas_custom_key_failover/test.py	141424
test_storage_kafka/test_kafka_zone_awareness.py	140649
test_keeper_ttl_nodes/test.py	138457
test_system_clusters_actual_information/test.py	138413
test_stop_insert_when_disk_close_to_full/test.py	137228
test_dictionary_ddl_on_cluster/test.py	136473
test_scheduler_query/test.py	136447
test_drop_database_replica/test.py	136272
test_dictionaries_all_layouts_separate_sources/test_executable_cache.py	136048
test_plain_rewritable_backward_compatibility/test.py	134775
test_log_query_probability/test.py	133449
test_modify_engine_on_restart/test_uuid_shaped_template.py	133048
test_group_by_top_k_distributed/test.py	132868
test_keeper_map/test.py	132377
test_refreshable_mv_skip_old_temp_table_ddls/test.py	131887
test_create_as_select_on_cluster_distributed/test.py	131210
test_distributed_index_analysis/test.py	131128
test_encrypted_disk/test.py	129586
test_postgresql_protocol/test.py	128588
test_distributed_plan_replicated_merge_tree/test.py	127280
test_keeper_zookeeper_converter/test.py	125762
test_prometheus_protocols/test_different_table_engines.py	125006
test_throttling/test.py	124399
test_storage_kafka/test_commit_timeout_during_broker_pause.py	123956
test_backward_compatibility/test_stripelog_empty_insert_upgrade.py	123742
test_storage_oracle/test.py	123672
test_parallel_replicas_custom_key_load_balancing/test.py	123308
test_backward_compatibility/test_custom_s3_disk_remote_url_allow_hosts.py	121741
test_backward_compatibility/test_restore_sql_user_defined_functions.py	120600
test_restore_replica/test.py	119783
test_replicated_merge_tree_s3/test.py	119769
test_storage_iceberg_with_spark/test_manifest_compaction.py	119601
test_mutations_hardlinks/test.py	119476
test_arrowflight_storage/test.py	118868
test_storage_iceberg_with_spark/test_writes_mutate_delete.py	118120
test_storage_iceberg_with_spark/test_writes_create_partitioned_table.py	117891
test_cluster_discovery/test.py	117802
test_restore_replica_metadata_version/test.py	117433
test_async_insert_pool_saturation/test.py	117139
test_mutations_with_tampered_parts/test.py	116815
test_ddl_worker_replicas/test.py	116731
test_scheduler_cpu/test.py	116565
test_version_update_after_mutation/test.py	116350
test_storage_iceberg_disks/test.py	115946
test_quota/test.py	115763
test_recovery_replica/test.py	114840
test_database_backup/test.py	114729
test_native_gcs/test.py	114542
test_MemoryTracking/test.py	114052
test_iceberg_rest_catalog_server/test.py	113729
test_recompression_ttl/test.py	113404
test_attach_without_fetching/test.py	113068
test_backward_compatibility/test_aggregate_function_state_contingency_functions.py	110991
test_backward_compatibility/test_geometry_parts_compatibility.py	110438
test_backup_restore_azure_blob_storage/test.py	109828
test_distributed_ddl_parallel/test.py	109462
test_backward_compatibility/test_data_lake_upgrade.py	109285
test_s3_plain_rewritable_rotate_tables/test.py	109177
test_storage_elasticsearch/test.py	108535
test_storage_iceberg_schema_evolution/test_tuple_evolved_nested.py	108249
test_s3_plain_rewritable_crash_recovery/test.py	107682
test_storage_paimon_with_spark/test_incremental_read.py	106986
test_tmp_policy/test.py	105618
test_s3_cluster_restart/test.py	105367
test_system_merges/test.py	104230
test_check_table/test.py	104051
test_storage_iceberg_with_spark/test_row_lineage_pruning.py	103558
test_postgresql_ssl/test.py	103346
test_backup_restore_keeper_map/test.py	102943
test_distributed_plan_dictionary_fallback/test.py	102492
test_parallel_replicas_snapshot_from_initiator/test.py	100749
test_format_schema_source/test.py	100677
test_reloading_storage_configuration/test.py	100661
test_mutations_with_merge_tree/test.py	99282
test_dictionaries_postgresql/test.py	98725
test_storage_iceberg_no_spark/test_iceberg_inverted_manifest_bounds.py	98418
test_storage_paimon_with_spark/test_metadata_cache.py	98241
test_disk_configuration/test.py	98020
test_streaming_engines_definer_interserver_secret/test.py	97521
test_migration_deduplication_hash/test.py	96903
test_storage_kafka/test_produce_http_interface.py	96806
test_partition/test.py	94915
test_alter_moving_garbage/test.py	94592
test_distributed_inter_server_secret/test.py	94443
test_database_remote/test.py	94157
test_storage_iceberg_no_spark/test_identity_partition_column_projection.py	93983
test_storage_kafka/test_zookeeper_locks.py	93423
test_executable_user_defined_function/test.py	93118
test_backup_restore_on_cluster_with_checksum_data_file_name/test.py	92905
test_index_filename_upgrade/test.py	92461
test_totp_auth/test_totp.py	92451
test_zookeeper_config/test_secure.py	92158
test_disk_access_storage/test.py	91988
test_backward_compatibility/test_aggregate_function_state_tuple_return_type.py	91814
test_replicated_merge_tree_detached_copy_after_restart/test.py	91311
test_prometheus_protocols/test_insert_select.py	90055
test_arrowflight_interface/test_type_matrix.py	89976
test_hedged_requests_parallel/test.py	89265
test_storage_iceberg_with_spark/test_writes_mutate_update.py	89133
test_executable_dictionary/test.py	89101
test_unique_key_sst/test.py	89080
test_inserts_with_keeper_retries/test.py	88960
test_storage_nats/test_nats_credentials_rotation.py	88417
test_kafka_bad_messages/test_mv_target_missing.py	88230
test_backward_compatibility/test_array_count_return_type.py	87820
test_merge_tree_load_parts/test.py	87614
test_attach_foreign_part_level_reset/test.py	87553
test_database_cluster/test.py	87427
test_backward_compatibility/test_restore_alias_table.py	87308
test_random_inserts/test.py	87188
test_alter_settings_or_comment_on_cluster/test.py	87116
test_dictionaries_mysql/test.py	86901
test_keeper_password/test.py	86210
test_replicated_user_defined_functions/test.py	86072
test_backup_restore_on_cluster/test_disallow_concurrency.py	85889
test_plain_rewritable_snapshot/test.py	85883
test_server_reload/test.py	85805
test_backward_compatibility/test_iceberg_maintenance.py	85782
test_backup_source_grants/test.py	85633
test_scheduler_cpu_preemptive/test.py	84096
test_settings_profile/test.py	83980
test_rename_column/test.py	83156
test_paimon_primary_key/test.py	83027
test_host_regexp_multiple_ptr_records/test.py	82978
test_storage_iceberg_with_spark/test_query_condition_cache.py	82906
test_replication_credentials/test.py	81773
test_s3_table_function_with_http_proxy/test.py	81708
test_s3_table_function_with_https_proxy/test.py	81673
test_backups_from_disk/test.py	81380
test_database_disk_setting/test.py	81182
test_replicated_merge_tree_compatibility/test.py	80932
test_s3_cluster/test.py	80713
test_storage_iceberg_with_trino/test.py	80626
test_cluster_discovery/test_auxiliary_keeper.py	80524
test_ldap_external_user_directory/test.py	80308
test_keeper_reconfig_replace_leader_in_one_command/test.py	80225
test_log_family_hdfs/test.py	79700
test_ttl_drop_not_postponed_by_size/test.py	79408
test_keeper_remove_rejoin_leader/test.py	79402
test_always_fetch_merged/test.py	79335
test_storage_paimon_with_spark/test_partition_pruning.py	79283
test_access_control_with_custom_setup/test.py	79245
test_storage_iceberg_schema_evolution/test_array_evolved_with_struct.py	78875
test_lightweight_update_on_cluster_replicated/test.py	78667
test_parallel_replicas_distributed_skip_shards/test.py	78336
test_sparsity_exact_num_defaults_compat/test.py	78180
test_drop_replica_with_auxiliary_zookeepers/test.py	78061
test_remote_blobs_naming/test_backward_compatibility.py	78004
test_lightweight_updates_compatibility/test.py	77986
test_serialization_kind_stack_validation/test.py	77920
test_modify_engine_on_restart/test.py	77858
test_replicated_database_interserver_host/test.py	77837
test_system_metrics/test.py	77718
test_storage_s3_queue/test_parallel_inserts.py	77624
test_storage_iceberg_no_spark/test_writes_stale_insert_after_alter.py	77398
test_allow_non_metadata_alters_on_cluster/test.py	77362
test_storage_iceberg_with_spark/test_metadata_file_format_with_uuid.py	77234
test_restore_external_engines/test.py	76900
test_ddl_create_then_alter_offline_replica/test.py	76702
test_dictionaries_dependency_xml/test.py	76516
test_storage_policies/test.py	76414
test_storage_iceberg_with_spark/test_schema_evolution_with_time_travel.py	76328
test_system_flush_logs/test.py	76232
test_detach_detached_name_cross_disk/test.py	76182
test_system_start_stop_listen/test.py	76001
test_backward_compatibility/test_pr_protocol_with_stream_id.py	75980
test_cross_replication/test.py	75887
test_storage_kafka/test_intent_sizes.py	75591
test_dictionary_lazy_load/test.py	75468
test_keeper_snapshot_chunked_transfer/test_concurrent.py	74928
test_query_runner/test.py	74902
test_set_engine_row_policy_serialized_plan/test.py	74566
test_storage_kafka/test_locks_refresh_polls.py	74400
test_keeper_opentelemetry_tracing/test.py	74205
test_globs_in_filepath/test.py	74001
test_storage_iceberg_with_spark/test_metadata_file_selection.py	73995
test_client_auto_secure_port/test.py	73772
test_storage_paimon_with_spark/test_schema_evolution.py	73727
test_server_startup_and_shutdown_logs/test.py	73675
test_keeper_back_to_back/test.py	73605
test_prometheus_protocols/test_prometheus_query_log.py	73502
test_storage_iceberg_schema_evolution/test_evolved_schema_complex.py	73462
test_storage_paimon_with_spark/test_flink_writer.py	73250
test_https_replication/test.py	73116
test_parallel_replicas_custom_key/test.py	71813
test_database_iceberg_hdfs_location/test.py	71720
test_storage_kafka/test_avro_schema_registry.py	71356
test_consistant_parts_after_move_partition/test.py	71342
test_keeper_as_server/test.py	70997
test_insert_into_distributed/test.py	70887
test_external_database_marker_fsync/test.py	70872
test_delayed_replica_failover/test.py	70815
test_string_aggregation_compatibility/test.py	70732
test_storage_paimon_with_spark/test_fault_tolerance.py	70514
test_server_overload/test.py	70474
test_storage_iceberg_with_spark/test_optimize.py	70445
test_cluster_discovery/test_dynamic_clusters.py	70344
test_storage_iceberg_with_spark/test_maintenance_spark_tables.py	70179
test_keeper_reconfig_remove_many/test.py	69940
test_user_valid_until/test.py	69823
test_database_hdfs_read_grant/test.py	69766
test_alter_user_disallowed_auth_methods/test.py	69748
test_postgresql_kill_query/test.py	69403
test_storage_nats/test_nats_constrained_concurrency.py	69268
test_distributed_ddl/test_replicated_alter.py	69043
test_auth_method_grants_deferred_expiry/test.py	68682
test_replicated_merge_tree_encryption_codec/test.py	68398
test_lightweight_updates/test.py	68320
test_backward_compatibility/test_lightweight_delete_normal_projection_upgrade.py	68266
test_storage_iceberg_with_spark/test_data_manifest_decode_concurrency.py	67876
test_clickhouse_server_wait_server_pool/test.py	67566
test_file_schema_inference_cache/test.py	67463
test_mark_cache_profile_events/test.py	67294
test_jbod_ha/test.py	67241
test_http_failover/test.py	66994
test_mysql_handshake_timeout/test.py	66992
test_access_storage_fsync/test.py	66893
test_user_memory_tracker_log_drift/test.py	66414
test_backward_compatibility/test_projection_key_stored_name_upgrade.py	66269
test_keeper_three_nodes_two_alive/test.py	66208
test_skip_empty_columns/test.py	65976
test_replicated_table_attach/test.py	65877
test_backward_compatibility/test_bucketed_map_order.py	65798
test_merge_tree_s3_failover/test.py	65190
test_modify_engine_on_restart/test_lazy_load_tables.py	65068
test_storage_redis/test.py	65034
test_redirect_url_storage/test.py	64554
test_storage_iceberg_with_spark/test_schema_inference.py	64368
test_storage_s3_queue/test_sts_smoke.py	64187
test_storage_iceberg_with_spark/test_drop_partition_whole_manifest.py	64062
test_storage_s3_queue/test_foreign_processing_state.py	64047
test_multi_access_storage_role_management/test.py	63324
test_keeper_block_acl/test.py	63148
test_grpc_fatal_error/test.py	62398
test_azure_blob_storage_plain_rewritable/test.py	62336
test_limited_replicated_fetches/test.py	62012
test_max_waiting_queries/test.py	61803
test_backup_restore_on_cluster/test_huge_concurrent_restore.py	61670
test_storage_iceberg_no_spark/test_incremental_refreshable_mv_iceberg.py	61549
test_storage_iceberg_concurrent/test_concurrent_reads.py	61174
test_text_log_level_after_reload/test.py	60851
test_paimon_deletion_vectors/test.py	60537
test_arrowflight_interface/test_sql_server.py	60407
test_distributed_format/test.py	60158
test_query_cache_on_disk/test.py	60125
test_table_function_mongodb/test.py	60051
test_memory_limit_observer/test.py	59741
test_database_disk/test.py	59708
test_alter_on_mixed_type_cluster/test.py	59619
test_sharding_key_from_default_column/test.py	59531
test_dictionaries_replace/test.py	59226
test_ssh/test.py	58930
test_storage_iceberg_with_spark/test_writes_create_table.py	58902
test_mysql_kill_query/test.py	58392
test_keeper_disks/test.py	58366
test_storage_kafka/test_message_broker_pool_resize.py	58007
test_insert_distributed_load_balancing/test.py	57790
test_async_insert_memory/test.py	57786
test_rocksdb_options/test.py	57576
test_parallel_replicas_failover/test.py	57115
test_storage_iceberg_with_spark/test_explicit_metadata_file.py	57104
test_packed_io/test.py	56988
test_https_replication/test_change_ip.py	56775
test_no_merges_volume_ttl/test.py	56619
test_backward_compatibility/test_block_marshalling.py	56492
test_replicated_merge_tree_encrypted_disk/test.py	56184
test_keeper_max_append_byte_size/test.py	56005
test_storage_azure_blob_storage/test_cluster.py	55773
test_keeper_snapshots/test.py	55730
test_modify_engine_on_restart/test_table_readonly.py	55724
test_azure_blob_storage_native_copy/test.py	55720
test_attach_tampered_detached_parts/test.py	55687
test_storage_iceberg_with_spark/test_iceberg_snapshot_reads.py	55661
test_distributed_ddl_password/test.py	55635
test_backup_restore_new/test_shutdown_wait_backup.py	55601
test_grpc_protocol/test.py	55530
test_keeper_mntr_pressure/test.py	55424
test_replicated_merge_tree_wait_on_shutdown/test.py	55378
test_keeper_auth/test.py	55354
test_prometheus_protocols/test_async_insert.py	54916
test_attach_broken_detached_part/test.py	54846
test_keeper_persistent_watches/test.py	54777
test_scheduler_cpu_parking/test.py	54564
test_parallel_replicas_protocol/test.py	54349
test_postgresql_remote_host_filter/test.py	54143
test_temporary_data_in_cache/test.py	54130
test_background_operations_config/test.py	54123
test_replicated_database_recover_digest_mismatch/test.py	54035
test_mutation_row_mask_set_limit/test.py	53891
test_backup_restore_on_cluster/test_two_shards_two_replicas.py	53698
test_storage_iceberg_with_spark/test_row_lineage.py	53394
test_zookeeper_config_load_balancing/test.py	53088
test_replicated_database_cluster_groups/test.py	53030
test_graphite_merge_tree/test.py	53023
test_statistics_minmax_upgrade/test.py	52946
test_server_metadata_files/test.py	52873
test_modify_engine_on_restart/test_auxiliary_zookeeper.py	52787
test_iceberg_disk_client_replacement/test.py	52581
test_settings_constraints/test.py	52565
test_keeper_force_recovery/test.py	52184
test_arrowflight_interface/test.py	52166
test_old_parts_finally_removed/test.py	52109
test_attach_partition_using_copy/test.py	52022
test_keeper_nodes_move/test.py	51971
test_dictionary_asynchronous_metrics/test.py	51888
test_storage_iceberg_schema_evolution/test_struct_with_nested_array_evolved.py	51672
test_keeper_shutdown_connections/test.py	51570
test_mutations_in_partitions_of_merge_tree/test.py	51522
test_lazy_load_tables_replica_status/test.py	51430
test_consistent_parts_after_clone_replica/test.py	51270
test_replace_partition/test.py	51192
test_storage_iceberg_interoperability_azure/test_interoperability.py	51174
test_async_insert_adaptive_busy_timeout/test.py	51073
test_modify_engine_on_restart/test_unsafe_name.py	51048
test_analyzer_compatibility/test.py	51004
test_disk_checker/test.py	50947
test_send_request_to_leader_replica/test.py	50942
test_ddl_on_cluster_stop_waiting_for_offline_hosts/test.py	50900
test_keeper_nodes_remove/test.py	50767
test_graphite_merge_tree_typed/test.py	50763
test_config_zk_invalid_yaml_from_include/test.py	50598
test_storage_iceberg_with_spark/test_writes_schema_evolution.py	50572
test_storage_paimon_with_spark/test_hdfs.py	50542
test_backup_restore_workload_entities/test.py	50358
test_quorum_inserts_parallel/test.py	50287
test_storage_iceberg_with_spark/test_delete_files.py	50183
test_backward_compatibility/test_replicated_database_logs_to_keep.py	50164
test_keeper_nodes_add/test.py	49996
test_scheduler_cached_disk/test.py	49789
test_read_only_table/test.py	49724
test_version_update/test.py	49686
test_access_control_on_cluster/test.py	49662
test_keeper_4lw_reconfiguration_retry/test.py	49505
test_reload_auxiliary_zookeepers/test.py	49423
test_keeper_map_retries/test.py	49277
test_system_ddl_worker_queue/test.py	49166
test_keeper_snapshot_small_distance/test.py	49111
test_storage_iceberg_schema_evolution/test_array_map_evolved_with_struct.py	48622
test_storage_delta_disks/test.py	48561
test_warning_broken_tables/test.py	48550
test_storage_alias_replicated/test.py	48287
test_matview_union_replicated/test.py	48156
test_topk_alpha_map_compatibility/test.py	48054
test_part_loading_tree_rollback/test.py	48032
test_concurrent_queries_restriction_by_query_kind/test.py	47961
test_replicated_merge_tree_with_auxiliary_zookeepers/test.py	47934
test_fetch_partition_should_reset_mutation/test.py	47517
test_database_iceberg_nessie_catalog/test.py	47252
test_grant_and_revoke/test_without_table_engine_grant.py	47167
test_named_collections_if_exists_on_cluster/test.py	47162
test_shutdown_wait_unfinished_queries/test.py	47032
test_encrypted_disk_replication/test.py	46968
test_max_suspicious_broken_parts_replicated/test.py	46886
test_parallel_replicas_increase_error_count/test.py	46641
test_fetch_partition_from_auxiliary_zookeeper/test.py	46582
test_storage_iceberg_schema_evolution/test_map_evolved_nested.py	46510
test_compatibility_merge_tree_settings/test.py	46404
test_group_array_element_size/test.py	46390
test_storage_paimon_with_spark/test_engines.py	46383
test_parallel_replicas_dist_over_dist/test.py	46352
test_https_s3_table_function_with_http_proxy_no_tunneling/test.py	46185
test_backup_restore_on_cluster/test_slow_rmt.py	46143
test_keeper_refuse_committed_rollback/test.py	46083
test_modify_engine_on_restart/test_ordinary.py	45862
test_fetch_partition_with_outdated_parts/test.py	45602
test_on_cluster_timeouts/test.py	45533
test_distributed_ddl_on_cross_replication/test.py	45358
test_backup_restore_on_cluster_s3_credentials/test.py	45338
test_storage_s3/test_sts.py	45289
test_azure_workload_identity/test.py	45107
test_config_substitutions/test.py	44966
test_disabled_access_control_improvements/test_row_policy.py	44868
test_concurrent_threads_soft_limit/test.py	44816
test_s3_list_objects_empty_page/test.py	44464
test_replicated_s3_zero_copy_drop_partition/test.py	44416
test_storage_iceberg_with_spark/test_async_metadata_refresh.py	44241
test_backup_restore_on_cluster/test_different_versions.py	44123
test_backup_restore_s3/test_remote_host_filter_s3_bucket.py	43860
test_max_rows_to_read_leaf_with_view/test.py	43859
test_backup_restore/test.py	43775
test_storage_numbers/test.py	43746
test_storage_iceberg_no_spark/test_iceberg_time_column.py	43738
test_reload_clusters_config/test.py	43682
test_part_uuid/test.py	43577
test_storage_kafka/test_schema_registry_skip_bytes.py	43459
test_kafka_bad_messages/test_1.py	43292
test_prometheus_protocols/test_upgrade_from_prealpha.py	43278
test_database_hms/test_ttransport_exception_reproduction.py	43110
test_backup_restore_on_cluster/test_fsync_different_versions.py	43081
test_storage_iceberg_with_spark_cache/test_metadata_cache.py	43048
test_zookeeper_config/test.py	42968
test_race_condition_for_replicated_merge_tree/test.py	42932
test_seccomp/test.py	42354
test_part_check_direct_io/test.py	42193
test_variant_escaping_merge_tree_compatibility/test.py	42110
test_storage_policy_cache_layers_of_one_disk/test.py	41711
test_keeper_znode_time/test.py	41701
test_system_detached_tables/test.py	41590
test_config_decryption/test_wrong_settings.py	41564
test_non_default_compression/test.py	41341
test_keeper_reconfig_validation/test.py	41214
test_replicated_common_pool_refusal/test.py	41178
test_keeper_four_word_command/test.py	40526
test_ssl_cert_authentication/test.py	40490
test_block_sql_entities_targeting_xml_users/test.py	40424
test_backward_compatibility/test_rocksdb_upgrade.py	40328
test_async_metrics_key_values_mode/test.py	40250
test_distributed_insert_backward_compatibility/test.py	40191
test_keeper_readahead/test.py	40168
test_storage_iceberg_interoperability_local/test_interoperability.py	39948
test_broken_tmp_txn_version_startup/test.py	39940
test_file_cluster/test.py	39868
test_drop_replica/test.py	39694
test_dictionaries_redis/test_long.py	39614
test_access_cache_recompute_coalescing/test.py	39500
test_disks_app_func/test.py	39488
test_keeper_multinode_simple/test.py	39485
test_prometheus_protocols/test_query_api.py	39469
test_s3_disk_connections_soft_limit/test.py	39452
test_storage_iceberg_with_spark/test_writes_with_partitioned_table.py	39381
test_replicated_fetches_min_part_level/test.py	39236
test_storage_iceberg_with_spark/test_bucket_partition_pruning.py	38794
test_create_table_as_table_function_engine/test.py	38710
test_zookeeper_config/test_password.py	38629
test_parallel_replicas_feature_tier/test.py	38439
test_backward_compatibility/test_ip_types_binary_compatibility.py	38332
test_dictionary_allow_read_expired_keys/test_dict_get.py	38136
test_keeper_container_nodes/test.py	37886
test_prometheus_protocols/test_native_histograms.py	37853
test_distributed_plan_opentelemetry/test.py	37738
test_interserver_marker_requires_cluster_secret/test.py	37268
test_insert_over_http_query_log/test.py	37252
test_attach_with_different_projections_or_indices/test.py	37235
test_storage_iceberg_schema_evolution/test_full_drop.py	37176
test_stored_definition_replay/test.py	37115
test_storage_iceberg_with_spark/test_merge_manifests_on_append.py	37057
test_backward_compatibility/test_parallel_replicas_protocol.py	36978
test_alternative_keeper_config/test.py	36913
test_join_set_family_s3/test.py	36888
test_zookeeper_info_number_overflow/test.py	36757
test_storage_kafka/test_batch_slow_7.py	36697
test_settings_constraints_distributed/test.py	36613
test_modify_engine_on_restart/test_storage_policies.py	36460
test_backup_restore_storage_policy/test.py	36383
test_dictionaries_config_reload/test.py	36260
test_force_drop_table/test.py	36243
test_parts_delete_zookeeper/test.py	36170
test_disabled_access_control_improvements/test_users_without_row_policies_can_read_rows.py	36112
test_backward_compatibility/test_native_type_names_secondary_query.py	36077
test_storage_iceberg_with_spark/test_metadata_file_selection_from_version_hint.py	36077
test_dremio_engine/test.py	36036
test_replicated_access/test.py	35997
test_prometheus_endpoint/test.py	35774
test_executable_user_defined_functions_config_reload/test.py	35724
test_s3_cluster_insert_select/test.py	35554
test_keeper_http_command_shutdown/test.py	35524
test_alter_database_on_cluster/test.py	35504
test_keeper_dynamic_settings/test.py	35484
test_reload_zookeeper/test.py	35427
test_atomic_drop_table/test.py	35372
test_storage_kafka_sasl/test.py	35372
test_keeper_max_request_size/test.py	35320
test_zookeeper_connection_log/test.py	35262
test_database_hms/test.py	35250
test_storage_paimon_with_spark/test_scale.py	35187
test_keeper_incorrect_config/test.py	35040
test_parallel_replicas_alias_columns/test.py	35003
test_s3_storage_conf_proxy/test.py	34894
test_keeper_4lw_reconfiguration/test.py	34876
test_backup_restore_s3_role_arn/test.py	34840
test_enable_user_name_access_type/test.py	34675
test_storage_iceberg_with_spark/test_explanation.py	34569
test_database_biglake_service_account/test.py	34563
test_backward_compatibility/test_adaptive_codec.py	33932
test_reload_client_certificate/test.py	33623
test_ddl_alter_query/test.py	33612
test_storage_nats/test_nats_tls.py	33560
test_max_authentication_methods_per_user/test.py	33507
test_opentelemetry_trace_view/test.py	33498
test_odbc_interaction/test.py	33413
test_play_reconcile_startup/test.py	33386
test_storage_rabbitmq/test_rabbitmq_tls.py	33356
test_dot_in_user_name/test.py	33311
test_startup_scripts/test.py	33172
test_keeper_session_refuse_stale_server/test.py	33170
test_zookeeper_fallback_session/test.py	33157
test_cleanup_after_start/test.py	32956
test_keeper_profiler/test.py	32943
test_max_suspicious_broken_parts/test.py	32861
test_force_deduplication/test.py	32722
test_log_family_s3/test.py	32645
test_aligned_cache_s3/test.py	32536
test_replicated_fetches_timeouts/test.py	32202
test_keeper_reconfig_replace_leader/test.py	32153
test_modify_engine_on_restart/test_mv.py	32151
test_storage_paimon_with_spark/test_table_functions.py	31932
test_distributed_async_insert_for_node_changes/test.py	31640
test_userspace_page_cache/test.py	31546
test_storage_iceberg_with_spark/test_manifest_list_partition_pruning.py	31498
test_undrop_query/test.py	31498
test_storage_iceberg_interoperability_local/test_truncate_int_partition.py	31332
test_attach_partition_with_large_destination/test.py	31302
test_backup_restore_s3/test_backup_metadata_only.py	31287
test_japanese_tokenizer/test.py	31264
test_disabled_access_control_improvements/test_select_from_system_tables.py	31209
test_move_partition_to_volume_async/test.py	31179
test_suggestions/test.py	31171
test_mutations_with_projection/test.py	31170
test_select_access_rights/test_from_system_tables.py	31132
test_db_ordinary_deprecated_warning/test.py	31070
test_max_connections/test.py	30966
test_rocksdb_rename_data_loss/test.py	30774
test_profile_max_sessions_for_user/test.py	30672
test_s3_client_refresh/test.py	30660
test_dictionaries_select_all/test.py	30575
test_storage_iceberg_schema_evolution/test_struct_with_nested_map_evolved.py	30563
test_storage_s3/test_invalid_env_credentials.py	30537
test_acme_tls/test_multi_node.py	30388
test_storage_iceberg_with_spark/test_column_names_with_dots.py	30385
test_s3_style_link/test.py	30375
test_session_log/test.py	30349
test_acme_tls/test_single_node.py	30333
test_paimon_rest_catalog/test.py	30314
test_keeper_snapshot_rotation_race/test.py	30160
test_mq_remote_host_filter/test.py	30068
test_ttl_multilevel_group_by/test.py	30063
test_reloading_settings_from_users_xml/test.py	30047
test_modify_engine_on_restart/test_zk_path_exists.py	29903
test_distributed_respect_user_timeouts/test.py	29842
test_user_directories/test.py	29766
test_replica_group_clusters/test_replica_group_clusters.py	29660
test_query_cache_on_disk_size_limit/test.py	29652
test_ddl_worker_non_leader/test.py	29634
test_keeper_persistent_log_multinode/test.py	29628
test_arrowflight_storage/test_nullable_struct.py	29611
test_data_type_default_nullable_ddl_replay/test.py	29577
test_dictionaries_wait_for_load/test.py	29538
test_grpc_arrowflight_listen_hosts/test.py	29378
test_storage_iceberg_with_spark/test_lifetime_sources_bug.py	29331
test_keeper_reconfig_remove/test.py	29317
test_parallel_replicas_no_replicas/test.py	29294
test_materialize_projections_on_merge/test.py	29277
test_storage_iceberg_with_spark/test_writes_partition_transforms_utc.py	29271
test_auth_method_grants_on_cluster/test.py	29256
test_asynchronous_metrics_pk_bytes_fields/test.py	29056
test_distributed_plan_worker_exchange_port/test.py	28901
test_remove_stale_moving_parts/test.py	28900
test_temporary_data/test.py	28785
test_storage_s3_queue/test_file_iterator_ttl.py	28631
test_keeper_s3_snapshot/test.py	28494
test_backward_compatibility/test_aggregation_with_out_of_order_buckets.py	28478
test_distributed_structure_fetch/test.py	28408
test_storage_rabbitmq/test_shutdown.py	28406
test_modify_engine_on_restart/test_args.py	28298
test_auth_method_valid_until_stateful_protocols/test.py	28274
test_keeper_http_control_cli/test.py	28202
test_mongodb_kill_query/test.py	28184
test_distributed_over_distributed/test.py	28174
test_search_orphaned_parts/test.py	28166
test_compression_nested_columns/test.py	28101
test_async_insert_queue_metrics/test.py	28093
test_storage_iceberg_no_spark/test_writes_manifest_list_partition_summary.py	28050
test_storage_paimon_with_spark/test_concurrent_reads.py	28042
test_keeper_snapshot_on_exit/test.py	28040
test_keeper_feature_flags_config/test.py	27878
test_hot_reload_storage_policy/test.py	27864
test_cache_bypass_on_disk_failure/test.py	27793
test_replication_without_zookeeper/test.py	27772
test_keeper_broken_logs/test.py	27759
test_backward_compatibility/test_functions.py	27648
test_config_substitutions_xml_escape/test.py	27533
test_set_default_role_on_cluster_initial_user/test.py	27417
test_parallel_replicas_plan_interserver_secret/test.py	27400
test_storage_iceberg_with_spark/test_writes_commit_retry_reuses_manifests.py	27312
test_disk_unknown_config_element/test.py	27259
test_disable_insertion_and_mutation/test.py	27239
test_external_http_authenticator/test.py	27162
test_replicated_access/test_invalid_entity.py	27138
test_storage_iceberg_with_spark/test_file_stats_logging.py	27135
test_storage_paimon_with_spark/test_schema_change_without_commit.py	27125
test_storage_iceberg_with_spark/test_format_version_upgrade.py	27058
test_groupBitmapAnd_on_distributed/test_groupBitmapAndState_on_distributed_table.py	27014
test_keeper_raft_cert_reload/test.py	26987
test_runtime_configurable_cache_size/test.py	26984
test_storage_delta_shuffles/test.py	26860
test_keeper_slow_member_backpressure/test.py	26712
test_patch_parts_stale_invalidated_columns/test.py	26705
test_validate_only_initial_alter_query/test_replicated_database.py	26687
test_storage_iceberg_with_spark/test_dropped_column_in_data_file.py	26665
test_ddl_worker_with_loopback_hosts/test.py	26657
test_incremental_refreshable_mv/test.py	26628
test_sqlite_kill_query/test.py	26622
test_groupBitmapAnd_on_distributed/test.py	26558
test_storage_iceberg_no_spark/test_iceberg_truncate.py	26553
test_input_format_parallel_parsing_memory_tracking/test.py	26394
test_sync_replica_on_cluster/test.py	26376
test_prometheus_protocols/test_write_read.py	26346
test_shutdown_ends_commit_sleep/test.py	26260
test_backup_restore_s3/test_throttling.py	26149
test_insert_into_distributed_sync_async/test.py	26115
test_force_restore_data_flag_for_keeper_dataloss/test.py	26112
test_placement_info/test.py	26098
test_parallel_replicas_skip_inactive_replicas/test.py	26076
test_keeper_log_gap_before_committed/test.py	26068
test_keeper_force_recovery_single_node/test.py	26034
test_merge_tree_s3_with_cache/test.py	26010
test_system_logs_comment/test.py	25992
test_reset_ddl_worker/test.py	25967
test_storage_iceberg_with_spark_cache/test_filesystem_cache.py	25928
test_extreme_deduplication/test.py	25893
test_format_avro_confluent/test.py	25857
test_settings_constraints_distributed_ddl/test.py	25816
test_system_queries/test.py	25778
test_drop_if_empty/test.py	25634
test_system_logs_hostname/test_replicated.py	25622
test_external_distinct_disk_limits/test.py	25570
test_covered_by_broken_exists/test.py	25503
test_storage_iceberg_no_spark/test_cross_bucket_data_files.py	25438
test_s3_table_functions/test.py	25409
test_keeper_persistent_log/test.py	25405
test_storage_iceberg_with_spark/test_writes_field_ids_spark_read.py	25305
test_experimental_codec_config_default/test.py	25290
test_rocksdb_read_only/test.py	25259
test_play_notebook/test.py	25256
test_interserver_dns_retires/test.py	25160
test_keeper_follower_metrics/test.py	25152
test_parallel_replicas_object_storage_tables/test.py	25132
test_permissions_drop_replica/test.py	25077
test_storage_iceberg_schema_evolution/test_nested_containers_evolved.py	24980
test_expired_auth_methods_on_cluster/test.py	24837
test_truncate_database/test_distributed.py	24819
test_backup_restore_s3_expired_token/test.py	24779
test_disabled_mysql_server/test.py	24742
test_webassembly_udf/test.py	24726
test_alter_settings_on_cluster/test.py	24699
test_part_log_table/test.py	24666
test_dictionary_allow_read_expired_keys/test_default_reading.py	24633
test_dictionary_allow_read_expired_keys/test_dict_get_or_default.py	24622
test_ddl_worker_retry_when_dropping_db_failed/test.py	24597
test_s3_table_function_with_proxy_credentials/test.py	24505
test_modify_engine_on_restart/test_unusual_path.py	24480
test_s3_access_headers/test.py	24360
test_storage_iceberg_no_spark/test_iceberg_uuid_manifest_bounds.py	24224
test_tcp_hello_string_limits/test.py	24070
test_keeper_azure_s3_plain/test.py	24012
test_alter_comment_on_cluster/test.py	23978
test_keeper_snapshots_multinode/test.py	23929
test_insert_into_distributed_through_materialized_view/test.py	23832
test_restart_server/test.py	23827
test_storage_iceberg_with_spark/test_writes_from_zero.py	23803
test_jbod_load_balancing/test.py	23751
test_match_process_uid_against_data_owner/test.py	23644
test_storage_paimon_with_spark/test_errors.py	23637
test_table_function_redis/test.py	23551
test_storage_iceberg_with_spark/test_geometry_types.py	23538
test_default_database_on_cluster/test.py	23292
test_storage_iceberg_with_spark/test_multiple_iceberg_file.py	23268
test_detached_parts_metrics/test.py	23244
test_storage_iceberg_no_spark/test_iceberg_inverted_delete_bounds.py	23122
test_keeper_unpreprocessed_logs_livelock/test.py	23110
test_distributed_ddl_on_database_cluster/test.py	22960
test_default_compression_in_mergetree_settings/test.py	22859
test_external_cluster/test.py	22846
test_azure_blob_storage_listobjects_prefix/test.py	22821
test_fix_metadata_version/test.py	22775
test_asynchronous_metric_log_table/test.py	22742
test_compressed_marks_restart/test.py	22732
test_arrowflight_interface/test_prepared_statement_limit.py	22727
test_settings_from_server/test.py	22723
test_oom_canary/test.py	22668
test_limit_after_until_distributed/test.py	22620
test_optimize_on_insert/test.py	22595
test_threadpool_readers/test.py	22568
test_backup_log/test.py	22542
test_bind_host/test.py	22400
test_storage_delta/test_writes_sts.py	22387
test_filesystem_layout/test.py	22380
test_broken_part_during_merge/test.py	22349
test_storage_paimon_with_spark/test_compaction.py	22345
test_zero_copy_lock_leak/test.py	22321
test_distributed_storage_configuration/test.py	22300
test_storage_iceberg_schema_evolution/test_decimal_evolved_nested.py	22263
test_storage_iceberg_no_spark/test_local_path_traversal.py	22180
test_webterminal/test.py	22172
test_sql_roles_for_xml_users/test.py	22159
test_keeper_reconfig_add/test.py	22148
test_storage_iceberg_with_spark/test_minmax_pruning_with_null.py	22138
test_mutation_fetch_fallback/test.py	22079
test_check_table_name_length_2/test.py	22013
test_user_defined_object_persistence/test.py	21970
test_move_partition_to_disk_on_cluster/test.py	21948
test_keeper_remove_acl/test.py	21938
test_distributed_default_database/test.py	21912
test_replica_is_active/test.py	21911
test_intersecting_parts/test.py	21903
test_replicated_database_alter_modify_order_by/test.py	21892
test_storage_iceberg_with_spark/test_writes_merge_manifests.py	21890
test_old_versions/test.py	21855
test_keeper_leader_metrics/test.py	21802
test_cow_policy/test.py	21795
test_storage_delta/test_cdf.py	21712
test_ddl_config_hostname/test.py	21694
test_refreshable_mv_definer_interserver_secret/test.py	21648
test_keeper_restore_from_snapshot/test_disk_s3.py	21598
test_keeper_in_flight_write_new_term/test.py	21588
test_acme_tls/test_no_certificate.py	21576
test_s3_storage_conf_new_proxy/test.py	21537
test_backward_compatibility/test.py	21522
test_cluster_discovery/test_password.py	21518
test_sql_user_defined_functions_on_cluster/test.py	21460
test_deduplicated_attached_part_rename/test.py	21456
test_replicated_merge_tree_thread_schedule_timeouts/test.py	21385
test_s3_low_cardinality_right_border/test.py	21365
test_executable_udf_names_in_system_query_log/test.py	21306
test_paimon_metadata_files_cache/test.py	21302
test_truncate_database/test_replicated.py	21274
test_introspection_port/test.py	21177
test_processors_profile_web_ui/test.py	21151
test_replicated_database_with_auxiliary_zookeepers/test.py	21115
test_ldap_follow_referrals/test.py	21050
test_profile_events_s3/test.py	20974
test_storage_iceberg_no_spark/test_manifest_length_cache_weight.py	20850
test_readonly_restricts_set_role/test.py	20840
test_backward_compatibility/test_aggregate_fixed_key.py	20743
test_peak_memory_usage/test.py	20619
test_storage_delta/test_azure_cluster.py	20597
test_storage_s3/test_parquet_prewhere.py	20541
test_http_limits/test_hard_limit.py	20516
test_storage_iceberg_with_spark/test_types.py	20488
test_ddl_worker_table_failed_to_load/test.py	20459
test_cluster_discovery/test_secure.py	20443
test_keeper_rejoin_removed_member_without_restart/test.py	20374
test_format_schema_on_server/test.py	20326
test_attach_table_from_s3_plain_readonly/test.py	20318
test_zookeeper_session_on_config_reload/test.py	20274
test_broken_unexpected_part_detached_once/test.py	20230
test_keeper_watches/test.py	20208
test_merge_tree_empty_parts/test.py	20189
test_keeper_read_during_close/test.py	20123
test_recovery_time_metric/test.py	20107
test_secrets_not_in_core_dump/test.py	20082
test_storage_iceberg_no_spark/test_startup_with_unavailable_bucket.py	20040
test_create_query_constraints/test.py	20012
test_multiple_authentication_methods/test.py	20000
test_config_reloader_interval/test.py	19927
test_s3_endpoint_settings_first_query/test.py	19925
test_system_reload_async_metrics/test.py	19925
test_statistics_mutation_session_gate/test.py	19854
test_aliases_in_default_expr_not_break_table_structure/test.py	19828
test_replica_can_become_leader/test.py	19770
test_system_reconnect_zookeeper/test.py	19758
test_storage_iceberg_with_spark/test_metadata_file_path_security.py	19706
test_access_for_functions/test.py	19687
test_http_header_limits/test.py	19676
test_prefer_global_in_and_join/test.py	19649
test_keeper_client_config/test.py	19604
test_storage_iceberg_no_spark/test_read_in_order_with_pyiceberg.py	19571
test_replicated_detach_table/test.py	19490
test_storage_iceberg_with_spark/test_writes_complex_type.py	19328
test_composable_protocols/test.py	19316
test_password_constraints/test.py	19294
test_keeper_catchup_response_queue/test.py	19292
test_os_thread_nice_value/test.py	19260
test_async_connect_to_multiple_ips/test.py	19250
test_s3_imds/test_simple.py	19245
test_remap_executable/test.py	19222
test_keeper_client/test.py	19061
test_early_memory_limit_exception/test.py	19024
test_shutdown_periodic_logs/test.py	18992
test_distributed_ddl_initiator_user_parser_limits/test.py	18720
test_storage_s3_queue/test_strict_insert_block_limits.py	18717
test_server_start_and_ip_conversions/test.py	18602
test_allowed_client_hosts/test.py	18542
test_replicated_engine_arguments/test.py	18491
test_storage_iceberg_schema_evolution/test_correct_column_mapper_is_chosen.py	18354
test_executable_user_defined_function_lifetime_reload/test.py	18316
test_replicated_merge_tree_config/test.py	18256
test_backward_compatibility/test_nullable_sparse_compatibility.py	18138
test_union_header/test.py	18106
test_parameterized_view/test.py	18089
test_storage_iceberg_with_spark/test_delete_manifest_decode_concurrency.py	18072
test_attach_table_normalizer/test.py	17939
test_storage_s3_queue/test_settings_parquet_memory_caps.py	17881
test_config_decryption/test_zk_secure.py	17862
test_geojson_format/test.py	17791
test_alter_update_cast_keep_nullable/test.py	17686
test_dictionary_allow_read_expired_keys/test_default_string.py	17684
test_restart_with_unavailable_azure/test.py	17673
test_distributed_async_insert_batch_recovery/test.py	17634
test_executable_user_defined_function/test_system_table.py	17620
test_azure_disk_unreachable/test.py	17618
test_arrowflight_interface/test_prepared_statement_ttl.py	17528
test_auth_method_grants_disabled_method/test.py	17518
test_no_password_existing_user/test.py	17499
test_storage_s3_queue/test_file_iterator_lost_lock.py	17494
test_zero_copy_expand_macros/test.py	17480
test_reload_certificate/test.py	17363
test_distributed_broken_files_stat/test.py	17298
test_scram_sha256_password_with_replicated_zookeeper_replicator/test.py	17243
test_storage_iceberg_with_spark/test_restart_broken_s3.py	17228
test_storage_iceberg_with_spark/test_partition_pruning_with_subquery_set.py	17179
test_storage_iceberg_with_spark/test_drop_partition_spark_overwrite_summary.py	17160
test_buffer_chain_shutdown_flush/test.py	17124
test_reader_executor_page_cache/test.py	17101
test_replicated_parse_zk_metadata/test.py	17097
test_paimon_spark_smoke/test.py	17045
test_async_logger_metrics/test.py	17044
test_reload_max_table_size_to_drop/test.py	17044
test_keeper_empty_multi/test.py	17028
test_storage_iceberg_with_spark/test_manifest_read_performance.py	17005
test_storage_gcp_auth/test.py	16994
test_dns_cache_coverage/test.py	16985
test_prometheus_before_tables/test.py	16903
test_unknown_column_dist_table_with_alias/test.py	16884
test_storage_iceberg_no_spark/test_writes_through_buffer.py	16824
test_fetch_memory_usage/test.py	16803
test_hypothetical_objects_failed_table_startup/test.py	16790
test_log_lz4_streaming/test.py	16782
test_storage_iceberg_no_spark/test_drop_partition_shared_manifest_key_metadata.py	16742
test_build_sets_from_multiple_threads/test.py	16684
test_prometheus_protocols/test_metadata_api.py	16632
test_remote_storage_engine_attach/test.py	16578
test_arrowflight_interface/test_session_options_settings_profile.py	16535
test_distributed_config/test.py	16392
test_replicating_constants/test.py	16372
test_timezone_config/test.py	16371
test_timeseries_partition_key_timezone/test.py	16358
test_rabbitmq_malicious_broker/test.py	16357
test_keeper_mntr_data_size/test.py	16335
test_max_temporary_data_size_on_disk/test.py	16332
test_cluster_all_replicas/test.py	16302
test_config_decryption/test_wrong_settings_zk.py	16285
test_merge_table_over_distributed/test.py	16265
test_disks_app_other_disk_types/test.py	16232
test_trace_log_build_id/test.py	16231
test_keeper_availability_zone/test.py	16203
test_shard_level_const_function/test.py	16151
test_storage_paimon_with_spark/test_reader_compat.py	16122
test_config_decryption/test_zk.py	16116
test_keeper_java_client/test.py	16071
test_config_not_overriding_args/test.py	16020
test_storage_iceberg_with_spark/test_writes_multiple_threads.py	16014
test_refreshable_mv_keeper_loss/test.py	15994
test_attach_backup_from_s3_plain/test.py	15988
test_tlsv1_3/test.py	15905
test_accept_invalid_certificate/test.py	15857
test_storage_iceberg_with_spark/test_single_iceberg_file.py	15806
test_storage_iceberg_with_spark/test_remove_orphan_files.py	15782
test_backward_compatibility/test_memory_bound_aggregation.py	15661
test_drop_no_local_path/test.py	15606
test_codec_encrypted/test.py	15595
test_aggregation_memory_efficient/test.py	15555
test_git_import/test.py	15452
test_spark_session_recovery/test.py	15332
test_tcp_with_proxy_interserver_mode/test.py	15332
test_insert_distributed_async_extra_dirs/test.py	15331
test_limit_materialized_view_count/test.py	15277
test_user_ip_restrictions/test.py	15182
test_backup_restore_s3/test_remote_host_filter.py	15168
test_keeper_restore_from_snapshot/test.py	15144
test_log_levels_update/test.py	15130
test_thread_pool_free_size_shutdown/test.py	15043
test_storage_s3_intelligent_tier/test.py	15038
test_storage_iceberg_no_spark/test_metadata_compression_codec_change.py	14929
test_plain_rewr_legacy_layout/test.py	14864
test_backup_restore_new/test_unwritten_backup_releases_destination.py	14840
test_native_protocol_grouped_writes/test.py	14756
test_settings_constraints_config_profiles/test.py	14702
test_zookeeper_info/test.py	14697
test_iceberg_azure_manifest_file_size/test.py	14632
test_postgresql_protocol/test_kill_query.py	14589
test_shard_names/test.py	14584
test_merge_tree_load_marks/test.py	14562
test_storage_dict/test.py	14511
test_storage_delta/test_imds.py	14499
test_http_connection_drain_before_reuse/test.py	14414
test_kerberos_auth/test.py	14304
test_storage_iceberg_with_spark/test_writes_mutate_v3.py	14275
test_attach_without_checksums/test.py	14272
test_ssh_keys_authentication/test.py	14260
test_user_grants_from_config/test.py	14196
test_jdbc_bridge_hang/test.py	14185
test_projection_rebuild_with_required_columns/test.py	14128
test_distributed_plan_send_logs/test.py	14074
test_storage_paimon_with_spark/test_spark_mutations.py	14072
test_user_zero_database_access/test_user_zero_database_access.py	14070
test_tcp_handler_connection_limits/test.py	14062
test_storage_iceberg_with_spark/test_iceberg_history_summary.py	14041
test_keeper_dynamic_log_level/test.py	13999
test_distributed_system_query/test.py	13978
test_merge_tree_prewarm_cache/test.py	13954
test_materialized_view_restart_server/test.py	13919
test_config_xml_full/test.py	13918
test_dictionary_custom_settings/test.py	13911
test_s3_with_https/test.py	13897
test_filesystem/test.py	13892
test_prometheus_protocols/test_label_values_api.py	13855
test_grpc_protocol_ssl/test.py	13849
test_arrowflight_interface/test_ticket_expiration.py	13828
test_database_iceberg_seaweedfs_catalog/test.py	13798
test_system_logs_global_settings/test.py	13755
test_storage_url_http_headers/test.py	13720
test_backward_compatibility/test_short_strings_aggregation.py	13696
test_failed_async_inserts/test.py	13688
test_async_metrics_in_cgroup/test.py	13654
test_http_dictionary_redirect_remote_host_filter/test.py	13632
test_storage_s3/test_s3_cache_host_port.py	13596
test_block_structure_mismatch/test.py	13580
test_trace_collector_serverwide/test.py	13570
test_parallel_replicas_skip_shards/test.py	13550
test_prometheus_protocols/test_query_cache.py	13518
test_concurrent_queries_for_all_users_restriction/test.py	13500
test_backward_compatibility/test_const_node_optimization.py	13477
test_storage_azure_blob_storage/test_check_after_upload.py	13475
test_ttl_to_disk_wrapped_by_cache/test.py	13466
test_metdata_cache_memory_leak/test.py	13424
test_storage_paimon_with_spark/test_types.py	13378
test_disabled_access_control_improvements/test_impersonate_user.py	13357
test_s3_aws_sdk_has_slightly_unreliable_behaviour/test.py	13306
test_storage_iceberg_with_spark/test_partition_by.py	13304
test_text_log_level/test.py	13291
test_shutdown_static_destructor_failure/test.py	13205
test_config_xml_yaml_mix/test.py	13204
test_user_query_log_disabled/test.py	13166
test_s3_imds/test_session_token.py	13125
test_backward_compatibility/test_normalized_count_comparison.py	13115
test_backward_compatibility/test_select_aggregate_alias_column.py	13102
test_enabling_access_management/test.py	13101
test_storage_delta/test_sts.py	13100
test_keeper_availability_zone_quorum_reads/test.py	13070
test_distributed_plan_cancel/test.py	12995
test_users_config_include_from_reload/test.py	12985
test_interserver_tables_status_auth/test.py	12950
test_mysql_protocol/test_kill_query.py	12936
test_storage_iceberg_interoperability_local/test_full_path_scheme.py	12910
test_keeper_secure_client/test.py	12892
test_keeper_four_word_command/test_allow_list.py	12890
test_allow_plaintext_and_no_password/test.py	12876
test_storage_iceberg_with_spark/test_local_table_safety.py	12861
test_merge_tree_settings_constraints/test.py	12857
test_config_yaml_full/test.py	12824
test_s3_storage_class_multipart/test.py	12733
test_storage_iceberg_with_spark/test_writes_spark_reads_empty_table.py	12728
test_config_yaml_main/test.py	12723
test_prometheus_protocols/test_federate_api.py	12660
test_prometheus_protocols/test_http_port.py	12593
test_custom_settings/test.py	12562
test_prometheus_protocols/test_series_api.py	12468
test_storage_iceberg_with_spark/test_cluster_table_function_with_partition_pruning.py	12415
test_disabled_access_control_improvements/test_settings_constraints_keep_readonly.py	12401
test_concurrent_queries_for_user_restriction/test.py	12399
test_config_yaml_merge_keys/test.py	12366
test_geoparquet/test.py	12336
test_prometheus_protocols/test_labels_api.py	12330
test_parquet_page_index/test.py	12318
test_config_xml_main/test.py	12277
test_http_dictionary_named_collection/test.py	12236
test_storage_iceberg_with_spark/test_writes_drop_table.py	12223
test_keeper_path_acl/test.py	12188
test_keeper_invalid_digest/test.py	12142
test_storage_iceberg_no_spark/test_optimize_rejects_equality_deletes.py	12115
test_storage_url_last_modified/test.py	12112
test_keeper_http_storage_control/test.py	12088
test_structured_logging_json/test.py	12057
test_dictionaries_null_value/test.py	12036
test_skip_local_missing_table/test.py	11955
test_system_grants_url_regexp/test.py	11942
test_inherit_multiple_profiles/test.py	11849
test_reload_query_masking_rules/test.py	11750
test_buffer_profile/test.py	11727
test_config_hide_in_preprocessed/test.py	11702
test_allow_implicit_no_password/test.py	11659
test_freeze_table/test.py	11618
test_storage_iceberg_with_spark/test_writes_create_version_hint.py	11609
test_keeper_and_access_storage/test.py	11589
test_keeper_compression/test_without_compression.py	11587
test_keeper_compression/test_with_compression.py	11582
test_backward_compatibility/test_insert_profile_events.py	11564
test_jemalloc_web_ui/test.py	11560
test_disk_types/test.py	11479
test_storage_iceberg_with_spark/test_writes_field_partitioning.py	11469
test_s3_non_deterministic_partition_by/test.py	11411
test_config_decryption/test.py	11388
test_storage_iceberg_with_spark/test_writes_table_statistics_ndv.py	11374
test_custom_dashboards/test.py	11364
test_dictionaries_with_invalid_structure/test.py	11334
test_remote_function_view/test.py	11231
test_s3_redirect_remote_host_filter/test.py	11194
test_read_temporary_tables_on_failure/test.py	11149
test_passing_max_partitions_to_read_remotely/test.py	11052
test_play_image_preview/test.py	11046
test_remote_prewhere/test.py	11042
test_server_keep_alive/test.py	10995
test_jemalloc_global_profiler/test.py	10913
test_backup_s3_storage_class/test.py	10880
test_overcommit_tracker/test.py	10857
test_keeper_memory_soft_limit/test.py	10839
test_s3_storage_class/test.py	10780
test_internal_queries_not_counted/test.py	10778
test_backward_compatibility/test_cte_distributed.py	10699
test_settings_randomization/test.py	10690
test_memory_limit/test.py	10678
test_docs_web_ui_links/test.py	10676
test_range_hashed_dictionary_types/test.py	10655
test_keeper_prometheus_opentelemetry/test.py	10643
test_userspace_page_cache/test_incorrect_limits.py	10629
test_dotnet_client/test.py	10627
test_ssh/test_options_propagation_enabled.py	10564
test_profile_settings_and_constraints_order/test.py	10523
test_endpoint_macro_substitution/test.py	10518
test_system_reload_async_metrics/test_async_metrics_invalid_settings.py	10491
test_arrowflight_session_log/test.py	10480
test_validate_threadpool_writer_pool_size/test.py	10467
test_filesystem_cache_uninitialized/test.py	10466
test_arrowflight_interface/test_prepared_statement_malformed_params.py	10461
test_storage_url_with_proxy/test.py	10428
test_relative_filepath/test.py	10379
test_cancel_freeze/test.py	10370
test_concurrent_hash_join_single_join_memory_limit/test.py	10358
test_webterminal_startup/test.py	10351
test_send_crash_reports/test.py	10291
test_play_passwordless_logins/test.py	10289
test_delayed_remote_source/test.py	10286
test_global_overcommit_tracker/test.py	10190
test_backward_compatibility/test_old_client_with_replicated_columns.py	10179
test_composable_protocol_without_global_ssl/test.py	10171
test_custom_http_handlers_per_protocol/test.py	10140
test_tcp_handler_interserver_listen_host/test_case.py	10133
test_host_regexp_hosts_file_resolution/test.py	10083
test_config_corresponding_root/test.py	10048
test_storage_iceberg_with_spark/test_writes_unsigned_integer_types.py	10041
test_http_auth_config_credentials/test.py	10040
test_filesystem_cache/test_size_limit_metric.py	9912
test_memory_profiler_min_max_borders/test.py	9910
test_play_json_pretty_print/test.py	9905
test_dirty_pages_force_purge/test.py	9898
test_merge_tree_check_part_with_cache/test.py	9896
test_logs_level/test.py	9868
test_format_cannot_allocate_thread/test.py	9863
test_trace_log_memory_context/test.py	9853
test_play_result_shaping/test.py	9829
test_tcp_query_body_oversized_read/test.py	9816
test_render_log_file_name_templates/test.py	9775
test_tcp_handler_http_responses/test_case.py	9708
test_storage_iceberg_with_spark/test_manifest_data_path_security.py	9671
test_prometheus_protocols/test_format_query_api.py	9663
test_storage_iceberg_with_spark/test_writes_bool_and_small_integer_types.py	9585
test_server_initialization/test.py	9477
test_storage_iceberg_with_spark/test_trivial_count_dangling_position_deletes.py	9358
test_storage_iceberg_with_spark/test_writes_split_offsets.py	9246
test_storage_iceberg_with_spark/test_pruning_nullable_bug.py	8788
test_disk_name_virtual_column/test.py	8760
test_storage_iceberg_no_spark/test_graceful_error_not_configured_iceberg_metadata_log.py	8096
test_storage_iceberg_with_spark/test_writes_float_bounds.py	7973
test_keeper_http_control_readiness/test.py	7593
test_storage_iceberg_with_spark/test_dates.py	7556
test_storage_iceberg_with_spark/test_parquet_variant.py	7404
test_storage_iceberg_with_spark/test_empty_sort_order.py	7299
test_storage_paimon_with_spark/test_snapshot_visibility.py	7237
test_storage_iceberg_with_spark/test_timestamptz_timezone.py	7032
test_keeper_three_nodes_start/test.py	6367
test_keeper_https_control_standalone_cluster/test.py	6133
test_keeper_https_control_cli/test.py	5282
test_storage_iceberg_with_spark/test_variant_type.py	5020
test_cgroup_limit/test.py	4946
test_storage_iceberg_with_spark/test_writes_different_path_format_error.py	4442
test_storage_iceberg_with_spark/test_puffin_output_format.py	4325
test_storage_iceberg_with_spark/test_multiple_partitions_on_one_column.py	4063
test_disks_app_interactive/test.py	3673
test_storage_iceberg_with_spark/test_relevant_iceberg_schema_chosen.py	3303
test_storage_iceberg_with_spark/test_compressed_metadata.py	3247
test_storage_iceberg_with_spark/test_minmax_pruning_for_arrays_and_maps_subfields_disabled.py	3239
test_jemalloc_percpu_arena/test.py	2373
test_clickhouse_test_abort_reap/test.py	1690
"""


def _parse_raw_durations(raw: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for line in raw.strip().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        # Accept both tab- and space-separated formats; last token is duration
        parts = line.split()
        try:
            duration = int(parts[-1])
        except Exception:
            continue
        path = " ".join(parts[:-1])
        out[path] = duration
    return out


TEST_DURATIONS: dict[str, int] = _parse_raw_durations(RAW_TEST_DURATIONS)

# The parallel phase of a merge-queue targeted run takes about 0.65 of the sum of the
# `TEST_DURATIONS` of its modules divided by the number of workers. Measured on 32 runs of
# 2026-12-22 and 2026-12-23: the selections of 75 to 92 minutes of `TEST_DURATIONS` (the
# selection budget is 90 minutes, `coverage_time_budget_ms`) took 10 to 14 minutes of pytest
# on 4 workers, a median factor of 0.61, and smaller selections are slower relative to their
# durations because of the cluster startup. With 0.5, a full 90-minute selection was planned at
# 11 minutes, fit in one batch, and ran 13 to 14 minutes against the 15-minute limit.
TARGETED_WALL_FACTOR = 0.65


def split_targeted_batches(
    tests: list[str],
    sequential: set[str],
    total_batches: int,
    num_workers: int,
    capacity_s: float,
) -> tuple[list[list[str]], int]:
    """Spread the targeted `tests` (in priority order) over at most `total_batches` batches.

    `tests` are modules (`test_x/test.py`) or test cases (`test_x/test.py::case`); the entries
    of one module stay in one batch, so its module-scoped fixtures start once. A module in
    `sequential` runs alone, so it costs its whole duration; a parallel one costs its duration
    over `num_workers`. Each module goes to the batch with the least estimated wall time so far,
    so every batch gets a share of the high-priority modules, and a batch that runs out of time
    cuts the tail of the ranking, not its head.

    Only as many batches are used as the estimate needs at `capacity_s` of wall time each, the
    first ones; the others get nothing and skip themselves. Returns the batches and that number.
    Deterministic: every batch job of a run computes the same split from the same selection.
    """
    assert total_batches >= 1 and num_workers >= 1 and capacity_s > 0
    by_module: dict[str, list[str]] = {}
    for test in tests:
        by_module.setdefault(test.split("::")[0], []).append(test)
    if not by_module:
        return [[] for _ in range(total_batches)], 0
    known = sorted(TEST_DURATIONS.values())
    default_ms = known[len(known) // 2]

    def wall_s(module: str) -> float:
        duration_s = TEST_DURATIONS.get(module, default_ms) / 1000 * TARGETED_WALL_FACTOR
        return duration_s if module in sequential else duration_s / num_workers

    walls = {module: wall_s(module) for module in by_module}
    needed = min(total_batches, max(1, -(-int(sum(walls.values())) // int(capacity_s))))
    batches: list[list[str]] = [[] for _ in range(total_batches)]
    loads = [0.0] * needed
    for module, entries in by_module.items():
        i = min(range(needed), key=lambda b: (loads[b], b))
        batches[i].extend(entries)
        loads[i] += walls[module]
    return batches, needed


def get_tests_execution_time(info: Info, job_options: str) -> dict[str, int]:
    assert info.updated_at
    start_time_filter = f"parseDateTimeBestEffort('{info.updated_at}')"

    build = job_options.split(",", 1)[0]

    query = f"""
        SELECT
            file,
            round(sum(test_duration_ms)) AS file_duration_ms
        FROM
        (
            SELECT
                splitByString('::', test_name)[1] AS file,
                median(test_duration_ms) AS test_duration_ms
            FROM checks
            WHERE (check_name LIKE 'Integration tests%')
                AND (check_name LIKE '%{build}%')
                AND (check_start_time >= ({start_time_filter} - toIntervalDay(20)))
                AND (check_start_time <= ({start_time_filter} - toIntervalHour(5)))
                AND ((head_ref = 'master') AND startsWith(head_repo, 'ClickHouse/'))
                AND (file != '')
                AND (test_status != 'SKIPPED')
                AND (test_status != 'FAIL')
            GROUP BY test_name
        )
        GROUP BY file
        ORDER BY ALL
        SETTINGS use_query_cache = 1, query_cache_ttl = 432000, query_cache_nondeterministic_function_handling = 'save', query_cache_share_between_users = 1
        FORMAT JSON
    """

    client = CIDBCluster()
    print(query)
    try:
        res = client.do_select_query(query, retries=5, timeout=20)
    except Exception as e:
        print(e)
        print(traceback.format_exc())
        return {}

    if not res:
        return {}
    try:
        import json

        data = json.loads(res)
        return {row["file"]: int(row["file_duration_ms"]) for row in data["data"]}
    except Exception as e:
        print(f"ERROR: Failed to parse CIDB response: {e}")
        return {}


def get_optimal_test_batch(
    tests: list[str],
    total_batches: int,
    batch_num: int,
    num_workers: int,
    job_options: str,
    info: Info = None,
) -> tuple[list[str], list[str]]:
    """
    @tests - all tests to run
    @total_batches - total number of batches
    @batch_num - current batch number
    @num_workers - number of parallel workers in a batch
    returns optimal subset of parallel tests for batch_num and optimal subset of sequential tests for batch_num, based on data in TEST_DURATIONS.
    Test files not present in TEST_DURATIONS will be distributed by round robin.
    The function optimizes tail latency of batch with num_workers parallel workers.
    The function works in a deterministic way, so that batch calculated on the other machine with the same input generates the same result.
    """
    # parallel_skip_prefixes sanity check. On LLVM coverage jobs the caller has
    # already removed the tests matching LLVM_COVERAGE_SKIP_PREFIXES, so a
    # TEST_CONFIGS entry that falls entirely under a skip prefix is legitimately
    # absent there and must not trip the staleness check.
    _is_llvm_coverage = "amd_llvm_coverage" in (job_options or "")
    for test_config in TEST_CONFIGS:
        if _is_llvm_coverage and any(
            test_config.prefix.startswith(skip_prefix)
            for skip_prefix in LLVM_COVERAGE_SKIP_PREFIXES
        ):
            continue
        assert any(
            test_file.removeprefix("./").startswith(test_config.prefix)
            for test_file in tests
        ), f"No test files found for prefix [{test_config.prefix}] in [{tests}]"

    sequential_test_modules = [
        test_file
        for test_file in tests
        if any(
            test_file.startswith(test_config.prefix) and test_config.is_sequential
            for test_config in TEST_CONFIGS
        )
    ]
    parallel_test_modules = [
        test_file for test_file in tests if test_file not in sequential_test_modules
    ]

    if batch_num > total_batches:
        raise ValueError(f"batch_num must be in [1, {total_batches}], got {batch_num}")

    # Helper: group tests by their top-level directory (prefix)
    #  same prefix tests are grouped together to minimize docker pulls in test fixtures in each job batch
    def group_by_prefix(items: list[str]) -> dict[str, list[str]]:
        groups: dict[str, list[str]] = {}
        for it in sorted(items):
            prefix = it.split("/", 1)[0]
            groups.setdefault(prefix, []).append(it)
        return groups

    # Parallel groups and Sequential groups separated to allow distinct packing
    parallel_groups = group_by_prefix(parallel_test_modules)
    # Sequential modules run one at a time, so each is its own unit and no directory has to fit one batch
    sequential_groups = {m: [m] for m in sorted(sequential_test_modules)}

    durations = TEST_DURATIONS

    # Compute group durations as sum of known test durations within the group
    # TODO: fix in private
    #   ERROR: Failed to get secret [PRIVATE_CI_DB_URL]
    # Do NOT enable this: it makes job setup non-deterministic (distribution of tests among batches differ day-to-day),
    # breaks local reproducibility, and adds an external API dependency that reduces reliability.
    # if info and not info.is_local_run:
    #     durations = get_tests_execution_time(info, job_options)
    #     if not durations:
    #         print("WARNING: CIDB durations not found, using static TEST_DURATIONS")
    #         durations = TEST_DURATIONS

    def groups_with_durations(groups: dict[str, list[str]]):
        known_groups: list[tuple[str, int]] = []  # (prefix, duration)
        unknown_groups: list[str] = []  # prefixes with zero known duration
        for prefix, items in sorted(groups.items()):
            dur = sum(durations.get(t, 0) for t in items)
            if dur > 0:
                known_groups.append((prefix, dur))
            else:
                unknown_groups.append(prefix)
        # Sort known by (-duration, prefix) for deterministic LPT
        known_groups.sort(key=lambda x: (-x[1], x[0]))
        # Sort unknown prefixes to make RR deterministic
        unknown_groups.sort()
        return known_groups, unknown_groups

    p_known, p_unknown = groups_with_durations(parallel_groups)
    s_known, s_unknown = groups_with_durations(sequential_groups)

    # Sequential batches: start from scaled parallel weights to account for worker concurrency
    sequential_batches: list[list[str]] = [[] for _ in range(total_batches)]
    sequential_weights: list[int] = [0] * total_batches

    # LPT assign known-duration sequential groups
    for prefix, dur in s_known:
        idx = min(range(total_batches), key=lambda i: (sequential_weights[i], i))
        # prefix, dur sorted in s_known starting with longest duration - keep the order in batches to decrease tail latency
        sequential_batches[idx].extend(sequential_groups[prefix])
        sequential_weights[idx] += dur

    # Round-robin assign unknown-duration sequential groups, least loaded batch first
    by_load = sorted(range(total_batches), key=lambda i: (sequential_weights[i], i))
    for i, prefix in enumerate(s_unknown):
        idx = by_load[i % total_batches]
        sequential_batches[idx].extend(sequential_groups[prefix])

    # Prepare batch containers and weights
    parallel_batches: list[list[str]] = [[] for _ in range(total_batches)]
    parallel_weights: list[int] = [w * num_workers for w in sequential_weights]

    # LPT assign known-duration parallel groups
    for prefix, dur in p_known:
        idx = min(range(total_batches), key=lambda i: (parallel_weights[i], i))
        # prefix, dur sorted in p_known starting with longest duration - keep the order in batches to decrease tail latency
        parallel_batches[idx].extend(parallel_groups[prefix])
        parallel_weights[idx] += dur

    # Sort tests within each batch by duration (longest first) to minimize tail latency
    # when tests are picked by workers from the queue
    for idx in range(total_batches):
        parallel_batches[idx].sort(key=lambda x: (-durations.get(x, 0), x))

    # Round-robin assign unknown-duration parallel groups
    for i, prefix in enumerate(p_unknown):
        idx = i % total_batches
        parallel_batches[idx].extend(parallel_groups[prefix])

    print(
        f"Batches parallel weights: [{[weight // num_workers // 1000 for weight in parallel_weights]}]"
    )

    # Sanity check (non-fatal): ensure total test count preserved
    total_assigned = sum(len(b) for b in parallel_batches) + sum(
        len(b) for b in sequential_batches
    )
    assert total_assigned == len(tests)

    return parallel_batches[batch_num - 1], sequential_batches[batch_num - 1]
