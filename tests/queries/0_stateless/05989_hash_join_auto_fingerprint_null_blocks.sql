SET enable_parallel_replicas = 0, serialize_query_plan = 0, join_algorithm = 'hash', hash_join_layout = 'serial';
SET max_threads = 1, max_insert_threads = 1, max_block_size = 8192, preferred_block_size_bytes = 0;
SET max_insert_block_size = 8192, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0, query_plan_optimize_join_order_limit = 1;
SET query_plan_convert_join_to_in = 0, query_plan_join_shard_by_pk_ranges = 0;
SET enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET use_query_cache = 0, experimental_join_fingerprint_mode = 4;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

CREATE TABLE fp_null_block_build (k UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE fp_null_block_probe (k Nullable(UInt64)) ENGINE = Memory;
INSERT INTO fp_null_block_build SELECT number, number + 1 FROM numbers(512);
INSERT INTO fp_null_block_probe SELECT number + 512 FROM numbers(8192);
INSERT INTO fp_null_block_probe SELECT NULL FROM numbers(8192);
-- A block can contain a match even when every sampled position is NULL.
INSERT INTO fp_null_block_probe SELECT if(number = 0, toUInt64(7), NULL) FROM numbers(8192);
-- A later block can use the retained index again.
INSERT INTO fp_null_block_probe SELECT if(number = 0, 11, number + 8192) FROM numbers(8192);

SELECT count(), sum(b.v) FROM fp_null_block_probe AS p ALL INNER JOIN fp_null_block_build AS b USING (k)
SETTINGS log_comment = '05989_null_blocks';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm
SELECT ProfileEvents['HashJoinAutoFingerprintSelected'] = arm,
       (ProfileEvents['HashJoinAutoFingerprintOrdinaryProbeDispatches'] > 0) = arm,
       ProfileEvents['HashJoinAutoFingerprintDisabled'] = 0,
       (ProfileEvents['HashJoinAutoFingerprintSampleRows'] > 4096) = arm
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05989_null_blocks'
ORDER BY event_time_microseconds DESC LIMIT 1;

DROP TABLE fp_null_block_probe;
DROP TABLE fp_null_block_build;
