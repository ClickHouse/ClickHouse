SET enable_parallel_replicas = 0, serialize_query_plan = 0, join_algorithm = 'hash', hash_join_layout = 'parallel';
SET max_threads = 1, max_insert_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0;
SET any_join_distinct_right_table_keys = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, experimental_join_fingerprint_mode = 4;
SET use_query_cache = 0, log_queries = 1, log_queries_probability = 1, log_profile_events = 1;
SET log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

DROP TABLE IF EXISTS fp_one_bucket_build;
DROP TABLE IF EXISTS fp_one_bucket_probe;
CREATE TABLE fp_one_bucket_build (k UInt64, k32 UInt32 DEFAULT toUInt32(k), v UInt64) ENGINE = Memory;
CREATE TABLE fp_one_bucket_probe (k UInt64, k32 Nullable(UInt32) DEFAULT nullIf(toUInt32(k), 3000001), phase UInt8) ENGINE = Memory;
INSERT INTO fp_one_bucket_build (k, v) SELECT number, number FROM numbers(131072);
INSERT INTO fp_one_bucket_build (k, v) VALUES (1048593, 1048593), (3000000, 3000000);

-- Dispersed misses select sixteen buckets. Leave the hot build key for the next block.
INSERT INTO fp_one_bucket_probe (k, phase)
WITH number + 1048576 AS k
SELECT if(k = 1048593, 1048611, k), 0 FROM numbers(1048576)
WHERE arrayAll(mask -> bitCount(bitAnd(k, mask)) % 2 = 0, [0x6386f2c2, 0xc70de584, 0x8e1bcb09, 0x1c379612]) ORDER BY k;

-- One bucket retires. Sparse zero keys still claim the right cell once, and the nullable key skips isolated NULLs.
INSERT INTO fp_one_bucket_probe (k, phase)
SELECT multiIf(number % 65536 = 1, 0, number % 65536 = 32, 3000001, 1048593), 1 FROM numbers(4194304);

SELECT count(), sum(b.v) FROM fp_one_bucket_probe AS p ANY INNER JOIN fp_one_bucket_build AS b ON p.k = b.k
SETTINGS log_comment = '05987_hot';

-- Return to all buckets. Only the previously unclaimed keys can match in this pass.
INSERT INTO fp_one_bucket_probe (k, phase) SELECT number, 2 FROM numbers(131072);
INSERT INTO fp_one_bucket_probe (k, phase) SELECT number, 3 FROM numbers(131072);

SELECT count(), sum(b.v), countIf(phase = 1 AND b.v = 0), countIf(phase = 1 AND b.v = 1048593), countIf(phase = 2), countIf(phase = 3)
FROM fp_one_bucket_probe AS p ANY INNER JOIN fp_one_bucket_build AS b ON p.k32 = b.k32
SETTINGS log_comment = '05987_k32';

SELECT count(), sum(b.v), countIf(phase = 1 AND b.v = 0), countIf(phase = 1 AND b.v = 1048593), countIf(phase = 2), countIf(phase = 3)
FROM fp_one_bucket_probe AS p ANY INNER JOIN fp_one_bucket_build AS b ON p.k = b.k
SETTINGS log_comment = '05987_k';

-- Keep one unmatched build row and all matching left rows, including the zero key in the hot phase.
SELECT count(), countIf(b.v = 3000000), countIf(b.v = 1048593), countIf(phase = 1 AND b.v = 0)
FROM fp_one_bucket_probe AS p RIGHT ALL JOIN fp_one_bucket_build AS b ON p.k = b.k
SETTINGS log_comment = '05987_right';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm
SELECT log_comment, ProfileEvents['HashJoinBuiltWithParallelLayout'] = 1,
       ProfileEvents['HashJoinFingerprintBuckets'] = if(arm, 16, 0),
       ProfileEvents['HashJoinAutoFingerprintDisabledBuckets'] = if(arm, 1, 0),
       (ProfileEvents['HashJoinAutoFingerprintOrdinaryProbeDispatches'] > 0) = arm
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05987_k32', '05987_k', '05987_right')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

-- Appending blocks dispersed across the active indexes adds no ordinary-only dispatches.
SELECT count() = 2 AND min(ordinary_dispatches) = max(ordinary_dispatches)
FROM
(
    SELECT log_comment, ProfileEvents['HashJoinAutoFingerprintOrdinaryProbeDispatches'] AS ordinary_dispatches
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05987_hot', '05987_k')
    ORDER BY event_time_microseconds DESC LIMIT 1 BY log_comment
);

DROP TABLE fp_one_bucket_probe;
DROP TABLE fp_one_bucket_build;
