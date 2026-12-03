SET enable_parallel_replicas = 0, serialize_query_plan = 0, join_algorithm = 'hash', hash_join_layout = 'parallel';
SET max_threads = 2, max_block_size = 65536, preferred_block_size_bytes = 0, join_use_nulls = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0;
SET enable_join_fixed_hash_table_conversion = 0, max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET use_query_cache = 0, log_queries = 1, log_queries_probability = 1, log_profile_events = 1;
SET log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

DROP TABLE IF EXISTS fp_parts_build;
DROP TABLE IF EXISTS fp_parts_probe;
CREATE TABLE fp_parts_build (k32 UInt32, k64 UInt64, v UInt64) ENGINE=Memory;
CREATE TABLE fp_parts_probe (k32 UInt32, k64 UInt64, uniform UInt64, id UInt64) ENGINE=Memory;
INSERT INTO fp_parts_build SELECT number, number, number + 1 FROM numbers(16384);
INSERT INTO fp_parts_build VALUES (0, 0, 16385);

-- The high four CRC32C bits are linear over the input bits. These four parity masks keep them
-- equal to the hash of zero, sending distinct probes to sixteen of the 256 physical buckets.
-- The uniform key sends the same number of probes to all buckets. Both streams match only zero.
INSERT INTO fp_parts_probe
WITH number + 1048576 AS raw,
     if(raw = 1048593, 0, raw) AS concentrated,
     rowNumberInAllBlocks() + 1048576 AS dispersed
SELECT concentrated, concentrated, if(raw = 1048593, 0, dispersed), if(raw = 1048593, 1, 2)
FROM numbers(2097152)
WHERE bitTest(bitCount(bitAnd(raw, 0x6386f2c2)), 0) = 0 AND
      bitTest(bitCount(bitAnd(raw, 0xc70de584)), 0) = 0 AND
      bitTest(bitCount(bitAnd(raw, 0x8e1bcb09)), 0) = 0 AND
      bitTest(bitCount(bitAnd(raw, 0x1c379612)), 0) = 0;

SELECT count(), sum(l.id), sum(r.v), countIf(l.id != 0 AND r.v != 0)
FROM fp_parts_probe AS l ALL FULL JOIN fp_parts_build AS r ON l.k32 = r.k32
SETTINGS experimental_join_fingerprint_mode = 0, log_comment = '05904_k32_0';
SELECT count(), sum(l.id), sum(r.v), countIf(l.id != 0 AND r.v != 0)
FROM fp_parts_probe AS l ALL FULL JOIN fp_parts_build AS r ON l.k32 = r.k32
SETTINGS experimental_join_fingerprint_mode = 1, log_comment = '05904_k32_1';
SELECT count(), sum(l.id), sum(r.v), countIf(l.id != 0 AND r.v != 0)
FROM fp_parts_probe AS l ALL FULL JOIN fp_parts_build AS r ON l.k32 = r.k32
SETTINGS experimental_join_fingerprint_mode = 2, log_comment = '05904_k32_2';
SELECT count(), sum(l.id), sum(r.v), countIf(l.id != 0 AND r.v != 0)
FROM fp_parts_probe AS l ALL FULL JOIN fp_parts_build AS r ON l.k32 = r.k32
SETTINGS experimental_join_fingerprint_mode = 4, log_comment = '05904_k32_4';
SELECT count(), sum(l.id), sum(r.v), countIf(l.id != 0 AND r.v != 0)
FROM fp_parts_probe AS l ALL FULL JOIN fp_parts_build AS r ON l.k64 = r.k64
SETTINGS experimental_join_fingerprint_mode = 4, log_comment = '05904_k64_4';
SELECT count(), sum(l.id), sum(r.v), countIf(l.id != 0 AND r.v != 0)
FROM fp_parts_probe AS l ALL FULL JOIN fp_parts_build AS r ON l.uniform = r.k64
SETTINGS experimental_join_fingerprint_mode = 4, log_comment = '05904_uniform_4';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm,
     multiIf(log_comment IN ('05904_k32_1', '05904_k32_2'), 256,
             arm AND log_comment IN ('05904_k32_4', '05904_k64_4'), 16, 0) AS expected_buckets
SELECT log_comment, ProfileEvents['HashJoinBuiltWithParallelLayout'] = 1,
       ProfileEvents['HashJoinFingerprintBuckets'] = expected_buckets,
       ProfileEvents['HashJoinFingerprintTables'] = (expected_buckets > 0),
       ProfileEvents['HashJoinAutoFingerprintDisabledBuckets'] = 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment IN ('05904_k32_0', '05904_k32_1', '05904_k32_2', '05904_k32_4', '05904_k64_4', '05904_uniform_4')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP TABLE fp_parts_probe;
DROP TABLE fp_parts_build;
