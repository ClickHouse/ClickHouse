SET enable_parallel_replicas = 0, serialize_query_plan = 0;
SET join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 1;
SET max_block_size = 65536, preferred_block_size_bytes = 0, use_query_cache = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0;
SET enable_join_fixed_hash_table_conversion = 0, max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1;
SET log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

DROP TABLE IF EXISTS fp_reuse_probe;
DROP TABLE IF EXISTS fp_reuse_build;
DROP TABLE IF EXISTS fp_reuse_keys;
CREATE TABLE fp_reuse_build (k UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE fp_reuse_keys (k UInt64) ENGINE = Memory;
CREATE TABLE fp_reuse_probe (repeated UInt64, mixed UInt64) ENGINE = Memory;
INSERT INTO fp_reuse_build SELECT number, number + 1 FROM numbers(131072);

-- Fix the four high CRC32C bucket bits. The first 65,536 keys are all distinct, absent,
-- and spread over sixteen buckets. Each later block revisits the first 128 keys.
INSERT INTO fp_reuse_keys WITH number + 1048576 AS k
SELECT k FROM numbers(1048576)
WHERE arrayAll(mask -> bitCount(bitAnd(k, mask)) % 2 = 0, [0x6386f2c2, 0xc70de584, 0x8e1bcb09, 0x1c379612]);
INSERT INTO fp_reuse_probe SELECT k, k FROM fp_reuse_keys ORDER BY k;
-- The fifth CRC32C bit separates eight hot buckets from eight that keep dispersed lookups.
INSERT INTO fp_reuse_probe
WITH (SELECT groupArray(k) FROM (SELECT k FROM fp_reuse_keys ORDER BY k LIMIT 128)) AS cycle,
     (SELECT groupArray(k) FROM (SELECT k FROM fp_reuse_keys WHERE bitCount(bitAnd(k, 0xb1c37961)) % 2 = 0 ORDER BY k)) AS dispersed,
     cycle[1 + number % length(cycle)] AS hot
SELECT hot, if(bitCount(bitAnd(hot, 0xb1c37961)) % 2, hot, dispersed[1 + number % length(dispersed)])
FROM numbers(4194304);

SELECT count(), sum(b.v) FROM fp_reuse_probe AS p ALL INNER JOIN fp_reuse_build AS b ON p.repeated = b.k
SETTINGS experimental_join_fingerprint_mode = 4, log_comment = '05979_repeated';
SELECT count(), sum(b.v) FROM fp_reuse_probe AS p ALL INNER JOIN fp_reuse_build AS b ON p.mixed = b.k
SETTINGS experimental_join_fingerprint_mode = 4, log_comment = '05979_mixed';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm
SELECT log_comment, ProfileEvents['HashJoinBuiltWithParallelLayout'] = 1,
       ProfileEvents['HashJoinFingerprintBuckets'] = if(arm, 16, 0),
       ProfileEvents['HashJoinAutoFingerprintDisabledBuckets'] = if(arm, if(log_comment = '05979_repeated', 16, 8), 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05979_mixed', '05979_repeated')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP TABLE fp_reuse_probe;
DROP TABLE fp_reuse_build;
DROP TABLE fp_reuse_keys;
