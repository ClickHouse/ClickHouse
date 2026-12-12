SET max_threads = 1, max_block_size = 4096, enable_parallel_replicas = 0, join_algorithm = 'hash', hash_join_layout = 'serial',
    query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, enable_join_runtime_filters = 0,
    query_plan_lazy_materialization_for_join = 0, enable_hash_join_row_store = 0,
    max_bytes_before_external_join = 6291456, max_bytes_ratio_before_external_join = 0;

CREATE TABLE rhs (k UInt64, id String, id2 String) ENGINE = Memory;
INSERT INTO rhs SELECT number, repeat(char(number % 256), 1000), repeat(char((number + 1) % 256), 1000) FROM numbers(4096);

-- The final size check for the single build block has a 6 MiB limit. Each payload occupies about 4 MiB.
SELECT r.* FROM numbers(4096) AS l ALL INNER JOIN (SELECT k, id FROM rhs) AS r ON l.number = r.k
SETTINGS log_comment = '05895_single' FORMAT Null;
SELECT r.* FROM numbers(4096) AS l ALL INNER JOIN (SELECT k, id, id AS id2 FROM rhs) AS r ON l.number = r.k
SETTINGS log_comment = '05895_alias' FORMAT Null;
SELECT r.* FROM numbers(4096) AS l ALL INNER JOIN rhs AS r ON l.number = r.k
SETTINGS log_comment = '05895_independent' FORMAT Null;

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] + ProfileEvents['JoinSpillingHashJoinSwitchedToMergeJoin'] AS switches
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05895_alias', '05895_independent', '05895_single')
ORDER BY log_comment, event_time_microseconds DESC LIMIT 1 BY log_comment;

DROP TABLE rhs;
