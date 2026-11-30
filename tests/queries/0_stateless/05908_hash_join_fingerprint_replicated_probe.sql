SET enable_parallel_replicas = 0, serialize_query_plan = 0, join_algorithm = 'hash', hash_join_layout = 'serial';
SET max_threads = 1, max_insert_threads = 1, max_block_size = 262144, max_insert_block_size = 262144, preferred_block_size_bytes = 0;
SET min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0, max_joined_block_size_rows = 0, max_joined_block_size_bytes = 0;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, joined_block_split_single_row = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, query_plan_join_shard_by_pk_ranges = 0, query_plan_min_columns_for_join_lazy_indexing = 1;
SET enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0, join_use_nulls = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, use_query_cache = 0;
SET log_queries = 1, log_profile_events = 1, log_queries_probability = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

DROP VIEW IF EXISTS fp_replicated_numeric;
DROP VIEW IF EXISTS fp_replicated_nullable;
DROP TABLE IF EXISTS fp_replicated_gate;
DROP TABLE IF EXISTS fp_replicated_build;
DROP TABLE IF EXISTS fp_replicated_probe;

CREATE TABLE fp_replicated_gate (g UInt8) ENGINE = Memory;
INSERT INTO fp_replicated_gate VALUES (0);
CREATE TABLE fp_replicated_build (k UInt32, v UInt64) ENGINE = Memory;
INSERT INTO fp_replicated_build SELECT toUInt32(number * 2654435761), number + 1 FROM numbers(4096);
CREATE TABLE fp_replicated_probe (id UInt64, g UInt8, k UInt32, nk Nullable(UInt32), allowed UInt8) ENGINE = Memory;
INSERT INTO fp_replicated_probe
SELECT number, number % 2, toUInt32(if(number % 64 = 0, number % 4096, number + 4096) * 2654435761) AS k,
       if(number % 8 = 2, NULL, k), number % 256 != 64
FROM numbers(262144);

-- The first join keeps even source rows. Its left payload reaches the second join through a replicated index.
CREATE VIEW fp_replicated_numeric AS
SELECT count(), sum(p.id), sum(b.v), countIf(b.v > 0)
FROM (SELECT p.id, p.k FROM fp_replicated_probe AS p ALL INNER JOIN fp_replicated_gate AS g ON p.g = g.g) AS p
ALL INNER JOIN fp_replicated_build AS b ON p.k = b.k;
CREATE VIEW fp_replicated_nullable AS
SELECT count(), sum(p.id), sum(b.v), countIf(b.v > 0)
FROM (SELECT p.id, p.nk, p.allowed FROM fp_replicated_probe AS p ALL INNER JOIN fp_replicated_gate AS g ON p.g = g.g) AS p
ALL LEFT JOIN fp_replicated_build AS b ON p.nk = b.k AND p.allowed;

SELECT * FROM fp_replicated_numeric SETTINGS experimental_join_fingerprint_mode = 0, log_comment = '05908_numeric_off';
SELECT * FROM fp_replicated_numeric SETTINGS experimental_join_fingerprint_mode = 2, log_comment = '05908_numeric_force';
SELECT * FROM fp_replicated_numeric SETTINGS experimental_join_fingerprint_mode = 4, log_comment = '05908_numeric_auto';
SELECT * FROM fp_replicated_nullable SETTINGS experimental_join_fingerprint_mode = 0, log_comment = '05908_nullable_off';
SELECT * FROM fp_replicated_nullable SETTINGS experimental_join_fingerprint_mode = 2, log_comment = '05908_nullable_force';
SELECT * FROM fp_replicated_nullable SETTINGS experimental_join_fingerprint_mode = 4, log_comment = '05908_nullable_auto';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS is_arm,
     endsWith(log_comment, '_auto') AND is_arm AS sampled,
     ProfileEvents['HashJoinAutoFingerprintInitialSampleRows'] AS eligible,
     ProfileEvents['HashJoinAutoFingerprintInitialSampleHits'] AS hits
SELECT log_comment,
       ProfileEvents['HashJoinFingerprintSIMDTables'] = (sampled OR endsWith(log_comment, '_force')),
       ProfileEvents['HashJoinAutoFingerprintSelected'] = sampled,
       multiIf(NOT sampled, eligible = 0, log_comment = '05908_numeric_auto', eligible = 4096, eligible BETWEEN 2800 AND 3300),
       if(sampled, hits BETWEEN 80 AND 160, hits = 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN
    ('05908_numeric_off', '05908_numeric_force', '05908_numeric_auto', '05908_nullable_off', '05908_nullable_force', '05908_nullable_auto')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP VIEW fp_replicated_numeric;
DROP VIEW fp_replicated_nullable;
DROP TABLE fp_replicated_probe;
DROP TABLE fp_replicated_build;
DROP TABLE fp_replicated_gate;
