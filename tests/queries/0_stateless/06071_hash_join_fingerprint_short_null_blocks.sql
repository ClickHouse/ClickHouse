SET enable_parallel_replicas = 0, serialize_query_plan = 0;
SET join_algorithm = 'hash', hash_join_layout = 'serial', max_threads = 1, max_insert_threads = 1;
SET max_block_size = 65536, preferred_block_size_bytes = 0, use_query_cache = 0;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_convert_join_to_in = 0;
SET query_plan_join_shard_by_pk_ranges = 0, query_plan_read_in_order_through_join = 0;
SET enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, experimental_join_fingerprint_mode = 4;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

CREATE TABLE fp_short_null_build (k UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE fp_short_null_probe (k Nullable(UInt64)) ENGINE = Memory;
INSERT INTO fp_short_null_build SELECT intHash64(number), number + 1 FROM numbers(65536);
INSERT INTO fp_short_null_probe SELECT intHash64(65536 + number) FROM numbers(65536);
-- Sampled blocks with no eligible keys should use ordinary lookup without retiring the index.
INSERT INTO fp_short_null_probe SELECT NULL FROM numbers(2096640) SETTINGS max_block_size = 4095;
-- Most 128-row blocks have no monitor position. Each still contains a real hit.
INSERT INTO fp_short_null_probe SELECT if(number % 128 = 0, intHash64(0), NULL) FROM numbers(16384) SETTINGS max_block_size = 128;
INSERT INTO fp_short_null_probe SELECT intHash64(131072 + number) FROM numbers(65536);

SELECT count(), sum(b.v) FROM fp_short_null_probe AS p ALL INNER JOIN fp_short_null_build AS b USING (k)
SETTINGS log_comment = '06071_short_null_blocks';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm
SELECT ProfileEvents['HashJoinAutoFingerprintSelected'] = arm,
       ProfileEvents['HashJoinAutoFingerprintDisabled'] = 0,
       if(arm, ProfileEvents['HashJoinAutoFingerprintOrdinaryProbeDispatches'] >= 512,
          ProfileEvents['HashJoinAutoFingerprintOrdinaryProbeDispatches'] = 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06071_short_null_blocks'
ORDER BY event_time_microseconds DESC LIMIT 1;

DROP TABLE fp_short_null_probe;
DROP TABLE fp_short_null_build;
