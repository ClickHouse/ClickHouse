SET enable_parallel_replicas = 0, serialize_query_plan = 0, join_algorithm = 'hash', hash_join_layout = 'parallel';
SET max_threads = 1, max_insert_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0;
SET enable_join_fixed_hash_table_conversion = 0, max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET experimental_join_fingerprint_mode = 4, use_query_cache = 0;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

CREATE TABLE fp_two_buckets_build (k UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE fp_two_buckets_probe (k UInt64) ENGINE = Memory;
INSERT INTO fp_two_buckets_build SELECT number, number + 1 FROM numbers(131072);

-- Distinct misses initially select sixteen buckets.
INSERT INTO fp_two_buckets_probe WITH number + 1048576 AS k
SELECT k FROM numbers(1048576)
WHERE arrayAll(mask -> bitCount(bitAnd(k, mask)) % 2 = 0, [0x6386f2c2, 0xc70de584, 0x8e1bcb09, 0x1c379612])
ORDER BY k;

-- The first two keys of the prefix hash to different buckets. Alternating them retires both.
INSERT INTO fp_two_buckets_probe SELECT if(number % 2 = 0, 1048593, 1048600) FROM numbers(2097152);

SELECT count(), sum(b.v) FROM fp_two_buckets_probe AS p ALL INNER JOIN fp_two_buckets_build AS b USING (k)
SETTINGS log_comment = '05998_two_retired_buckets';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm
SELECT ProfileEvents['HashJoinFingerprintBuckets'] = if(arm, 16, 0),
       ProfileEvents['HashJoinAutoFingerprintDisabledBuckets'] = if(arm, 2, 0),
       (ProfileEvents['HashJoinAutoFingerprintOrdinaryProbeDispatches'] > 0) = arm
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05998_two_retired_buckets'
ORDER BY event_time_microseconds DESC LIMIT 1;

DROP TABLE fp_two_buckets_probe;
DROP TABLE fp_two_buckets_build;
