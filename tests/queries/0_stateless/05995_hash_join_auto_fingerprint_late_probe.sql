SET enable_parallel_replicas = 0, serialize_query_plan = 0;
SET max_threads = 4, max_block_size = 65536, preferred_block_size_bytes = 0;
SET experimental_join_fingerprint_mode = 4, join_algorithm = 'hash', hash_join_layout = 'serial';
SET enable_join_fixed_hash_table_conversion = 0, enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 0, query_plan_convert_join_to_in = 0, query_plan_join_shard_by_pk_ranges = 0;
SET query_plan_optimize_join_order_limit = 0, query_plan_optimize_join_order_randomize = 0;
SET join_use_nulls = 0, use_query_cache = 0, use_query_condition_cache = 0;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

CREATE TABLE fp_history_build (k UInt64, v UInt32) ENGINE = Memory;
INSERT INTO fp_history_build SELECT number, number + 1 FROM numbers(19868);

-- Filtering invalidates the probe estimate. Each incoming block is too short to pay for construction alone.
CREATE VIEW fp_history_query AS
SELECT sum(b.v)
FROM
(
    SELECT if(number % 10 = 1, NULL, if(number = 0, toUInt64(0), number + 65536)) AS k
    FROM numbers_mt(4194304)
    WHERE number != 1
) AS p ALL LEFT JOIN fp_history_build AS b USING (k);

SELECT * FROM fp_history_query SETTINGS join_fingerprint_probe_history_blocks = 4, log_comment = '05995_four_blocks';
SELECT * FROM fp_history_query SETTINGS join_fingerprint_probe_history_blocks = 1, log_comment = '05995_one_block';
SELECT * FROM fp_history_query SETTINGS join_fingerprint_probe_history_blocks = 0, log_comment = '05995_off';
-- No stream can report this many blocks before EOF.
SELECT * FROM fp_history_query SETTINGS join_fingerprint_probe_history_blocks = 10000000, log_comment = '05995_long_interval';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm
SELECT log_comment, ProfileEvents['HashJoinAutoFingerprintCandidates'] = 1,
       ProfileEvents['HashJoinAutoFingerprintProbeEstimate'] = 0,
       ProfileEvents['HashJoinFingerprintTables'] = (arm AND log_comment IN ('05995_one_block', '05995_four_blocks')),
       ProfileEvents['HashJoinAutoFingerprintLateSelected'] = (arm AND log_comment IN ('05995_one_block', '05995_four_blocks'))
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('05995_four_blocks', '05995_one_block', '05995_off', '05995_long_interval')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP VIEW fp_history_query;
DROP TABLE fp_history_build;
