SET enable_parallel_replicas = 0, serialize_query_plan = 0, join_algorithm = 'hash', hash_join_layout = 'parallel';
SET max_threads = 1, max_insert_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, query_plan_join_shard_by_pk_ranges = 0, enable_join_runtime_filters = 0;
SET any_join_distinct_right_table_keys = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, experimental_join_fingerprint_mode = 4;
SET use_query_cache = 0, log_queries = 1, log_queries_probability = 1, log_profile_events = 1;
SET log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

DROP TABLE IF EXISTS fp_nullable_bucket_build;
DROP TABLE IF EXISTS fp_nullable_bucket_probe;
CREATE TABLE fp_nullable_bucket_build (k UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE fp_nullable_bucket_probe (k Nullable(UInt64)) ENGINE = Memory;
INSERT INTO fp_nullable_bucket_build SELECT number, number + 1 FROM numbers(131072);

-- Sixteen buckets initially receive distinct absent keys.
INSERT INTO fp_nullable_bucket_probe
WITH number + 1048576 AS k
SELECT k FROM numbers(1048576)
WHERE arrayAll(mask -> bitCount(bitAnd(k, mask)) % 2 = 0, [0x6386f2c2, 0xc70de584, 0x8e1bcb09, 0x1c379612])
ORDER BY k;

-- Half the rows have no probe key. The repeated miss retires its bucket while the others keep their indexes.
INSERT INTO fp_nullable_bucket_probe
SELECT if(number % 2 = 0, toNullable(toUInt64(1048593)), NULL) FROM numbers(2097152);

-- A sparse matching key in an otherwise identical block must still reach its cell.
INSERT INTO fp_nullable_bucket_probe
SELECT multiIf(number = 1, toNullable(toUInt64(7)), number % 2 = 0, toNullable(toUInt64(1048593)), NULL) FROM numbers(65536);

SELECT count(), sum(b.v) FROM fp_nullable_bucket_probe AS p ALL INNER JOIN fp_nullable_bucket_build AS b ON p.k = b.k
SETTINGS log_comment = '05991_nullable_bucket';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm
SELECT ProfileEvents['HashJoinFingerprintBuckets'] = if(arm, 16, 0),
       ProfileEvents['HashJoinAutoFingerprintDisabledBuckets'] = if(arm, 1, 0),
       (ProfileEvents['HashJoinAutoFingerprintOrdinaryProbeDispatches'] > 0) = arm
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05991_nullable_bucket'
ORDER BY event_time_microseconds DESC LIMIT 1;

DROP TABLE fp_nullable_bucket_probe;
DROP TABLE fp_nullable_bucket_build;
