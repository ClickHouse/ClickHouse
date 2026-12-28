-- Random settings limits: index_granularity=(8192, None); index_granularity_bytes=(10485760, None)
-- A top-K by `max` DESC or `min` ASC shares its hash table statistics across limits and with the aggregation without
-- the `LIMIT`. Checked through `AggregationPreallocatedElementsInHashTables`; 6e5 groups exceed the 5e5 preallocation bound.

SET max_threads = 1;
SET enable_parallel_replicas = 0;
SET collect_hash_table_stats_during_aggregation = 1;
SET max_size_to_preallocate_for_aggregation = 1000000000000;
-- Spilling stops the collection, an engaged adaptive aggregator ignores the hint.
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET enable_adaptive_aggregator = 0;
SET enable_group_by_top_k_optimization = 0;
SET query_plan_enable_optimizations = 1, query_plan_push_down_limit = 1, query_plan_aggregation_bucket_top_k = 1;
SET exact_rows_before_limit = 0;

DROP TABLE IF EXISTS t_05979;
CREATE TABLE t_05979 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_05979 SELECT number, number FROM numbers(600000);

SELECT count() FROM (EXPLAIN actions = 1 SELECT k, max(v) AS m FROM t_05979 GROUP BY k ORDER BY m DESC LIMIT 10)
WHERE explain LIKE '%Bucket top-K: 10 descending%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, sum(toUInt32(v)) AS s FROM t_05979 GROUP BY k ORDER BY s DESC LIMIT 10)
WHERE explain LIKE '%Bucket top-K: 10 descending%';

SELECT k, max(v) AS m FROM t_05979 GROUP BY k ORDER BY m DESC LIMIT 10 FORMAT Null SETTINGS log_comment = 'q05979_1a_max_limit_10_cold';
SELECT k, max(v) AS m FROM t_05979 GROUP BY k ORDER BY m DESC LIMIT 100 FORMAT Null SETTINGS log_comment = 'q05979_1b_max_limit_100';
SELECT k, max(v) AS m FROM t_05979 GROUP BY k FORMAT Null SETTINGS log_comment = 'q05979_1c_max_no_limit';
SELECT k, min(v) AS m FROM t_05979 GROUP BY k ORDER BY m ASC LIMIT 10 FORMAT Null SETTINGS log_comment = 'q05979_2a_min_limit_10_cold';
SELECT k, min(v) AS m FROM t_05979 GROUP BY k ORDER BY m ASC LIMIT 1000 FORMAT Null SETTINGS log_comment = 'q05979_2b_min_limit_1000';
SELECT k, sum(toUInt32(v)) AS s FROM t_05979 GROUP BY k ORDER BY s DESC LIMIT 10 FORMAT Null SETTINGS log_comment = 'q05979_3a_sum_limit_10_cold';
SELECT k, sum(toUInt32(v)) AS s FROM t_05979 GROUP BY k ORDER BY s DESC LIMIT 100 FORMAT Null SETTINGS log_comment = 'q05979_3b_sum_limit_100';
SELECT k, sum(toUInt32(v)) AS s FROM t_05979 GROUP BY k FORMAT Null SETTINGS log_comment = 'q05979_3c_sum_no_limit';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['AggregationPreallocatedElementsInHashTables']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND log_comment LIKE 'q05979\_%'
ORDER BY log_comment;

DROP TABLE t_05979;
