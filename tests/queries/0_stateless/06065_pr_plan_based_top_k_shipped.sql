-- Plan-based parallel replicas distribute a read selected for Top-K filtering: the replicas get it as a plain read
-- and select it for Top-K themselves. https://github.com/ClickHouse/ClickHouse/issues/131858

DROP TABLE IF EXISTS t_top_k;

CREATE TABLE t_top_k (id UInt64, v UInt64, INDEX v_minmax v TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8192, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_top_k SELECT number, (number * 2654435761) % 1000000007 FROM numbers(1000000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0;
SET use_top_k_dynamic_filtering = 1, use_skip_indexes_for_top_k = 1, query_plan_max_limit_for_top_k_optimization = 1000;
SET use_query_condition_cache = 0, optimize_read_in_order = 0;

SELECT 'distributed';
SELECT count() > 0 FROM (EXPLAIN description = 0 SELECT v FROM t_top_k ORDER BY v LIMIT 10 SETTINGS parallel_replicas_local_plan = 0)
WHERE explain LIKE '%ReadFromParallelReplicas%';
SELECT count() > 0 FROM (EXPLAIN description = 0 SELECT v FROM t_top_k ORDER BY v LIMIT 10 SETTINGS parallel_replicas_local_plan = 1)
WHERE explain LIKE '%ReadFromParallelReplicas%';

SELECT 'without parallel replicas';
SELECT v FROM t_top_k ORDER BY v LIMIT 10 SETTINGS enable_parallel_replicas = 0;
SELECT id, v FROM t_top_k WHERE id % 7 = 3 ORDER BY v DESC LIMIT 5 SETTINGS enable_parallel_replicas = 0;

SELECT 'local plan 0';
SELECT v FROM t_top_k ORDER BY v LIMIT 10 SETTINGS parallel_replicas_local_plan = 0;
SELECT id, v FROM t_top_k WHERE id % 7 = 3 ORDER BY v DESC LIMIT 5 SETTINGS parallel_replicas_local_plan = 0;

SELECT 'local plan 1';
SELECT v FROM t_top_k ORDER BY v LIMIT 10 SETTINGS parallel_replicas_local_plan = 1;
SELECT id, v FROM t_top_k WHERE id % 7 = 3 ORDER BY v DESC LIMIT 5 SETTINGS parallel_replicas_local_plan = 1;

-- The replicas select the read for Top-K: each installs `__topKFilter` in its own read, and the minmax index keeps
-- them to the granules that can hold the first rows.
SELECT v FROM t_top_k ORDER BY v LIMIT 10 FORMAT Null SETTINGS parallel_replicas_local_plan = 0, log_comment = '06065_replicas';
SYSTEM FLUSH LOGS query_log, text_log;
SELECT 'filter installed on every replica';
-- A replica logs its plan after optimizing it.
SELECT count() > 0, min(message LIKE '%__topKFilter%') FROM system.text_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND message LIKE 'Deserialized Query Plan:%'
    AND query_id IN (SELECT query_id FROM system.query_log WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE
        AND type = 'QueryFinish' AND NOT is_initial_query
        AND initial_query_id = (SELECT query_id FROM system.query_log WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE
            AND current_database = currentDatabase() AND log_comment = '06065_replicas' AND type = 'QueryFinish' AND is_initial_query));
SELECT 'granules skipped on the replicas';
SELECT read_rows < 1000000 / 2 FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE
    AND current_database = currentDatabase() AND log_comment = '06065_replicas' AND type = 'QueryFinish' AND is_initial_query;

DROP TABLE t_top_k;
