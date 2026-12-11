SET enable_parallel_replicas = 0, serialize_query_plan = 0;
SET join_algorithm = 'grace_hash', hash_join_layout = 'serial', max_threads = 1, max_insert_threads = 1;
SET grace_hash_join_initial_buckets = 2, grace_hash_join_max_buckets = 2;
SET max_bytes_before_external_join = 268435456, max_bytes_ratio_before_external_join = 0, max_rows_in_join = 0, max_bytes_in_join = 0;
SET max_block_size = 1048576, preferred_block_size_bytes = 0, use_query_cache = 0;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_convert_join_to_in = 0;
SET query_plan_join_shard_by_pk_ranges = 0, query_plan_read_in_order_through_join = 0;
SET enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0, enable_hash_join_row_store = 0, collect_hash_table_stats_during_joins = 0;
SET experimental_join_fingerprint_mode = 4, join_fingerprint_probe_history_blocks = 0;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

-- These CRC32C bit parities put every key in the delayed bucket of a two-bucket Grace join.
CREATE VIEW fp_delayed_keys AS SELECT intHash64(number) AS k FROM numbers({start:UInt64}, {length:UInt64})
WHERE bitCount(bitAnd(k, toUInt64(16007854763481025822))) % 2 = 1 AND bitCount(bitAnd(k, toUInt64(17717648951369555002))) % 2 = 0;
CREATE TABLE fp_delayed_build (k UInt64, v UInt32) ENGINE = Memory;
INSERT INTO fp_delayed_build SELECT k, 7 FROM fp_delayed_keys(start = 0, length = 131072) LIMIT 16384;
CREATE TABLE fp_delayed_probe (k UInt64) ENGINE = Memory;

-- Admit the index on one large block. Then repeat more keys than fit in any one replay block.
INSERT INTO fp_delayed_probe SELECT k FROM fp_delayed_keys(start = 1048576, length = 8388608) LIMIT 1048576 SETTINGS max_block_size = 8388608;
INSERT INTO fp_delayed_probe
WITH (SELECT groupArray(k) FROM (SELECT k FROM fp_delayed_keys(start = 16777216, length = 131072) LIMIT 8192)) AS cycle
SELECT cycle[1 + number % 8192] FROM numbers(8388608) SETTINGS max_block_size = 4095;
INSERT INTO fp_delayed_probe SELECT k FROM fp_delayed_build LIMIT 1;

SELECT count(), sum(b.v) FROM fp_delayed_probe AS p ALL INNER JOIN fp_delayed_build AS b USING (k)
SETTINGS log_comment = '06137_delayed_cycle';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm
SELECT ProfileEvents['ExternalJoinWritePart'] > 0 AND (NOT arm OR ProfileEvents['JoinDelayedJoinedTransformRowCount'] = 1),
       ProfileEvents['HashJoinAutoFingerprintSelected'] = arm,
       ProfileEvents['HashJoinAutoFingerprintDisabled'] = 0,
       (ProfileEvents['HashJoinAutoFingerprintOrdinaryProbeDispatches'] > 1) = arm
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06137_delayed_cycle'
ORDER BY event_time_microseconds DESC LIMIT 1;

DROP TABLE fp_delayed_probe;
DROP TABLE fp_delayed_build;
DROP VIEW fp_delayed_keys;
