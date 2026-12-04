-- A cached key count from a larger build must not make a join spill when the current build fits.
SET join_algorithm = 'hash', hash_join_layout = 'serial', max_threads = 1, max_block_size = 8192, preferred_block_size_bytes = 0;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 10;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, enable_join_runtime_filters = 0;
SET max_rows_in_join = 0, max_bytes_in_join = 0, collect_hash_table_stats_during_joins = 1;
SET max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 1450000, grace_hash_join_initial_buckets = 2;

CREATE TABLE rhs (seq UInt64, k UInt64, v UInt64) ENGINE = MergeTree ORDER BY seq
    SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0,
    ratio_of_defaults_for_sparse_serialization = 1;
-- The first eight blocks each add a key, so all eight are kept. They fit with a table for 1032 keys, not one for 32768.
CREATE VIEW low_keys AS SELECT number AS seq,
    if(seq % 8192 = 0 AND seq < 8 * 8192, 1024 + intDiv(seq, 8192), seq % 1024) AS k, k + 1 AS v
FROM numbers(1048576);
CREATE VIEW joined AS SELECT count() AS n, sum(r.v) AS payload_sum FROM numbers(32768) AS l ANY LEFT JOIN rhs AS r ON l.number = r.k;

INSERT INTO rhs SELECT * FROM low_keys;
SELECT * FROM joined SETTINGS log_comment = '06016_cold';

-- Keep the same table and join plan, but teach the cache a larger cardinality with 32 rows per key.
TRUNCATE TABLE rhs;
INSERT INTO rhs SELECT number, number % 32768 AS k, k + 1 FROM numbers(1048576);
SELECT * FROM joined SETTINGS max_bytes_before_external_join = '1Gi';

TRUNCATE TABLE rhs;
INSERT INTO rhs SELECT * FROM low_keys;
SELECT * FROM joined SETTINGS log_comment = '06016_warm';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'], ProfileEvents['ExternalJoinUncompressedBytes'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06016_cold', '06016_warm')
ORDER BY log_comment;

DROP VIEW joined;
DROP VIEW low_keys;
DROP TABLE rhs;
