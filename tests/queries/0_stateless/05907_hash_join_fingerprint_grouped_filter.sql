SET enable_parallel_replicas = 0, join_algorithm = 'hash', hash_join_layout = 'serial', max_threads = 1;
SET max_block_size = 193, max_joined_block_size_rows = 3, join_use_nulls = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET log_queries = 1, log_profile_events = 1, log_queries_probability = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

DROP VIEW IF EXISTS fp_groups_joined;
DROP TABLE IF EXISTS fp_groups_l;
DROP TABLE IF EXISTS fp_groups_r;
CREATE TABLE fp_groups_l (k Nullable(UInt32), id UInt64) ENGINE = Memory;
CREATE TABLE fp_groups_r (k Nullable(UInt32), id UInt64) ENGINE = Memory;
INSERT INTO fp_groups_l SELECT if(number % 13 = 0, NULL, number % 80), number + 1 FROM numbers(193);
INSERT INTO fp_groups_r SELECT if(number % 19 = 0, NULL, number % 70), number + 1 FROM numbers(210);

-- Each key can have several right rows. The small output limit forces the probe to resume inside the left block.
CREATE VIEW fp_groups_joined AS
SELECT l.id AS lid, r.id AS rid
FROM fp_groups_l AS l ALL FULL JOIN fp_groups_r AS r
ON l.k = r.k AND l.id % 5 != 0 AND l.id % 9 < r.id % 9;

SELECT count(), sum(lid), sum(rid), sum(lid * rid), countIf(lid = 0), countIf(rid = 0)
FROM fp_groups_joined
SETTINGS experimental_join_fingerprint_mode = 0, log_comment = '05907_group_0';
SELECT count(), sum(lid), sum(rid), sum(lid * rid), countIf(lid = 0), countIf(rid = 0)
FROM fp_groups_joined
SETTINGS experimental_join_fingerprint_mode = 1, log_comment = '05907_group_1';
SELECT count(), sum(lid), sum(rid), sum(lid * rid), countIf(lid = 0), countIf(rid = 0)
FROM fp_groups_joined
SETTINGS experimental_join_fingerprint_mode = 2, log_comment = '05907_group_2';

-- With one lookup per left row, the first 128 probes contain two full batches of hits.
-- The remaining misses and one late hit exercise the final partial batch and its missing tail.
SELECT count(), sum(p.id), sum(r.id), sum(p.id * r.id), countIf(r.id = 0)
FROM (SELECT number + 1 AS id, toUInt32(if(number < 128 OR number = 180, 1, 1000)) AS k FROM numbers(193)) AS p
ALL LEFT JOIN fp_groups_r AS r ON p.k = r.k
SETTINGS experimental_join_fingerprint_mode = 2, log_comment = '05907_two_batches';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['HashJoinFingerprintTables'], ProfileEvents['HashJoinFingerprintSIMDTables']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05907_group_0', '05907_group_1', '05907_group_2', '05907_two_batches')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP VIEW fp_groups_joined;
DROP TABLE fp_groups_l;
DROP TABLE fp_groups_r;
