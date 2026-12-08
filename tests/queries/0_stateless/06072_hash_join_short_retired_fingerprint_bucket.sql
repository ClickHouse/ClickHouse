SET enable_parallel_replicas = 0, serialize_query_plan = 0, join_algorithm = 'hash', hash_join_layout = 'parallel';
SET max_threads = 1, max_insert_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_convert_join_to_in = 0;
SET query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, experimental_join_fingerprint_mode = 4;
SET use_query_cache = 0, log_queries = 1, log_queries_probability = 1, log_profile_events = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

CREATE TABLE fp_short_build (k UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE fp_short_probe (k UInt64) ENGINE = Memory;
INSERT INTO fp_short_build SELECT number, number + 1 FROM numbers(131072);

-- Select sixteen buckets with distinct misses, then retire only the bucket containing 1048593.
INSERT INTO fp_short_probe WITH number + 1048576 AS k
SELECT k FROM numbers(1048576)
WHERE arrayAll(mask -> bitCount(bitAnd(k, mask)) % 2 = 0, [0x6386f2c2, 0xc70de584, 0x8e1bcb09, 0x1c379612]) ORDER BY k;
INSERT INTO fp_short_probe SELECT 1048593 FROM numbers(262144);
SELECT count(), sum(b.v) FROM fp_short_probe AS p ALL INNER JOIN fp_short_build AS b USING (k) SETTINGS log_comment = '06072_initial';

-- Each of eight sampled blocks and 32 tiny blocks contains a real hit in the retired bucket.
INSERT INTO fp_short_probe SELECT if(number % 4095 = 0, 32, 1048593) FROM numbers(32760) SETTINGS max_block_size = 4095;
INSERT INTO fp_short_probe SELECT if(number % 128 = 0, 32, 1048593) FROM numbers(4096) SETTINGS max_block_size = 128;
SELECT count(), sum(b.v) FROM fp_short_probe AS p ALL INNER JOIN fp_short_build AS b USING (k) SETTINGS log_comment = '06072_retired';

-- This mixed block hits both buckets. Its remaining probes all use the still-active bucket containing 1048600 and 41.
INSERT INTO fp_short_probe SELECT multiIf(number = 0, 32, number = 1, 41, 1048600) FROM numbers(4095);
SELECT count(), sum(b.v) FROM fp_short_probe AS p ALL INNER JOIN fp_short_build AS b USING (k) SETTINGS log_comment = '06072_mixed';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm
SELECT count() = 3 AND min(built) = max(built) AND min(built) = if(arm, 16, 0),
       min(retired) = max(retired) AND min(retired) = arm,
       maxIf(ordinary, log_comment = '06072_retired') = maxIf(ordinary, log_comment = '06072_initial') + if(arm, 40, 0),
       maxIf(ordinary, log_comment = '06072_mixed') = maxIf(ordinary, log_comment = '06072_retired')
FROM
(
    SELECT log_comment, ProfileEvents['HashJoinFingerprintBuckets'] AS built,
           ProfileEvents['HashJoinAutoFingerprintDisabledBuckets'] AS retired,
           ProfileEvents['HashJoinAutoFingerprintOrdinaryProbeDispatches'] AS ordinary
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06072_initial', '06072_retired', '06072_mixed')
    ORDER BY event_time_microseconds DESC LIMIT 1 BY log_comment
);

DROP TABLE fp_short_probe;
DROP TABLE fp_short_build;
