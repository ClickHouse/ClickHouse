SET enable_parallel_replicas = 0, serialize_query_plan = 0, join_algorithm = 'hash', hash_join_layout = 'parallel';
SET max_threads = 1, max_insert_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0;
SET any_join_distinct_right_table_keys = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, experimental_join_fingerprint_mode = 4;
SET use_query_cache = 0, log_queries = 1, log_queries_probability = 1, log_profile_events = 1;
SET log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

DROP TABLE IF EXISTS fp_terminal_part_build;
DROP TABLE IF EXISTS fp_terminal_part_probe;
DROP TABLE IF EXISTS fp_terminal_part_keys;
CREATE TABLE fp_terminal_part_build (k UInt64, k32 UInt32 DEFAULT toUInt32(k), v UInt64) ENGINE = Memory;
CREATE TABLE fp_terminal_part_probe (k UInt64, k32 UInt32 DEFAULT toUInt32(k), phase UInt8) ENGINE = Memory;
CREATE TABLE fp_terminal_part_keys (k UInt64) ENGINE = Memory;
INSERT INTO fp_terminal_part_build (k, v) SELECT number, number FROM numbers(131072);

-- Fix four CRC32C bits to concentrate the distinct prefix in sixteen buckets. Only the zero key matches.
INSERT INTO fp_terminal_part_keys WITH number + 1048576 AS k
SELECT k FROM numbers(1048576)
WHERE arrayAll(mask -> bitCount(bitAnd(k, mask)) % 2 = 0, [0x6386f2c2, 0xc70de584, 0x8e1bcb09, 0x1c379612]);
INSERT INTO fp_terminal_part_probe (k, phase) SELECT if(k = 1048593, 0, k), 0 FROM fp_terminal_part_keys ORDER BY k;

-- Repeated misses retire the selected indexes. The first subsequent pass must claim every
-- other build key once across all 256 buckets. The second pass must produce no matches.
INSERT INTO fp_terminal_part_probe (k, phase)
WITH (SELECT groupArray(k) FROM (SELECT k FROM fp_terminal_part_keys ORDER BY k LIMIT 128)) AS cycle
SELECT cycle[1 + number % 128], 1 FROM numbers(4194304);
INSERT INTO fp_terminal_part_probe (k, phase) SELECT number, 2 FROM numbers(131072);
INSERT INTO fp_terminal_part_probe (k, phase) SELECT number, 3 FROM numbers(131072);

SELECT count(), sum(b.v), countIf(phase = 0 AND b.v = 0), countIf(phase = 2), countIf(phase = 3)
FROM fp_terminal_part_probe AS p ANY INNER JOIN fp_terminal_part_build AS b ON p.k32 = b.k32
SETTINGS log_comment = '05985_key32';
SELECT count(), sum(b.v), countIf(phase = 0 AND b.v = 0), countIf(phase = 2), countIf(phase = 3)
FROM fp_terminal_part_probe AS p ANY INNER JOIN fp_terminal_part_build AS b ON p.k = b.k
SETTINGS log_comment = '05985_key64';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm
SELECT log_comment, ProfileEvents['HashJoinBuiltWithParallelLayout'] = 1,
       ProfileEvents['HashJoinFingerprintBuckets'] = if(arm, 16, 0),
       ProfileEvents['HashJoinAutoFingerprintDisabledBuckets'] = if(arm, 16, 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05985_key32', '05985_key64')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP TABLE fp_terminal_part_keys;
DROP TABLE fp_terminal_part_probe;
DROP TABLE fp_terminal_part_build;
