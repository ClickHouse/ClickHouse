SET enable_parallel_replicas = 0, serialize_query_plan = 0;
SET join_algorithm = 'hash', hash_join_layout = 'serial', max_threads = 1, max_insert_threads = 1;
SET max_block_size = 65536, preferred_block_size_bytes = 0, use_query_cache = 0;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_convert_join_to_in = 0;
SET query_plan_join_shard_by_pk_ranges = 0, query_plan_read_in_order_through_join = 0;
SET enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, experimental_join_fingerprint_mode = 4;
SET log_queries = 1, log_queries_probability = 1, log_profile_events = 1, log_queries_min_query_duration_ms = 0, log_queries_min_type = 'QUERY_FINISH';

CREATE TABLE fp_recur_b (k UInt64, v UInt32) ENGINE = Memory;
INSERT INTO fp_recur_b SELECT intHash64(number), number + 1 FROM numbers(16384);
CREATE TABLE fp_recur_p (i UInt32) ENGINE = Memory;
-- Each join first sees a full block of mostly distinct misses, then short blocks. Row zero matches.
INSERT INTO fp_recur_p SELECT number FROM numbers(65536);
INSERT INTO fp_recur_p SELECT number + 65536 FROM numbers(8388608) SETTINGS max_block_size = 4095;

SELECT count(), sum(b.v)
FROM (SELECT intHash64(if(i = 0, 0, 16384 + if(i < 65536, i, i % 8192))) AS k FROM fp_recur_p) AS p
ALL INNER JOIN fp_recur_b AS b USING (k)
SETTINGS log_comment = '06134_cycle';

SELECT count(), sum(b.v)
FROM (SELECT intHash64(if(i = 0, 0, 16384 + i)) AS k FROM fp_recur_p) AS p
ALL INNER JOIN fp_recur_b AS b USING (k)
SETTINGS log_comment = '06134_dispersed';

SELECT count(), sum(b.v)
FROM (SELECT intHash64(if(i = 0, 0, 16384 + if(i < 65536, i, 0))) AS k FROM fp_recur_p) AS p
ALL INNER JOIN fp_recur_b AS b USING (k)
SETTINGS log_comment = '06134_constant';

SELECT count(), sum(b.v)
FROM (SELECT intHash64(if(i = 0, 0, 16384 + if(i < 65536, i, intHash64(i) % 8192))) AS k FROM fp_recur_p) AS p
ALL INNER JOIN fp_recur_b AS b USING (k)
SETTINGS log_comment = '06134_random';

INSERT INTO fp_recur_b SELECT intHash64(16384 + number), 16385 + number FROM numbers(16384);
SELECT count(), sum(b.v)
FROM (SELECT intHash64(if(i = 0, 0, 32768 + if(i < 65536, i, i % 8192))) AS k FROM fp_recur_p) AS p
ALL INNER JOIN fp_recur_b AS b USING (k)
SETTINGS log_comment = '06134_dense_cycle';

SYSTEM FLUSH LOGS query_log;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm
SELECT log_comment, selected = arm,
       disabled = (arm AND log_comment = '06134_constant'),
       if(log_comment = '06134_cycle', (ordinary > 0) = arm, ordinary = 0)
FROM
(
    SELECT log_comment,
           ProfileEvents['HashJoinAutoFingerprintSelected'] AS selected,
           ProfileEvents['HashJoinAutoFingerprintDisabled'] AS disabled,
           ProfileEvents['HashJoinAutoFingerprintOrdinaryProbeDispatches'] AS ordinary
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish'
      AND log_comment IN ('06134_constant', '06134_cycle', '06134_dense_cycle', '06134_dispersed', '06134_random')
    ORDER BY event_time_microseconds DESC LIMIT 1 BY log_comment
)
ORDER BY log_comment;

DROP TABLE fp_recur_p;
DROP TABLE fp_recur_b;
