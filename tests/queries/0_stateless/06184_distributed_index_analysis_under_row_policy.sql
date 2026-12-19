-- Tags: no-random-merge-tree-settings, no-random-settings
-- - no-random-merge-tree-settings -- may change number of parts

-- The replicas analyze the indexes with `mergeTreeAnalyzeIndexes`, which is refused for a user whose rows of
-- the table are restricted by a row policy. A query of such a user analyzes the indexes locally.

DROP TABLE IF EXISTS t_dia_row_policy;
DROP ROW POLICY IF EXISTS policy_dia_row_policy ON t_dia_row_policy;

CREATE TABLE t_dia_row_policy (key Int, value Int) ENGINE = MergeTree ORDER BY key
    SETTINGS distributed_index_analysis_min_parts_to_activate = 0, distributed_index_analysis_min_indexes_bytes_to_activate = 0;
SYSTEM STOP MERGES t_dia_row_policy;
INSERT INTO t_dia_row_policy SELECT number, number * 100 FROM numbers(100000);
INSERT INTO t_dia_row_policy SELECT number, number * 100 FROM numbers(100000);

SET allow_experimental_parallel_reading_from_replicas = 0;
SET cluster_for_parallel_replicas = 'parallel_replicas';
SET max_parallel_replicas = 100;
SET distributed_index_analysis = 1;
SET distributed_index_analysis_for_non_shared_merge_tree = 1;
--- Ignore warnings when replica does not respond, and analysis is done on initiator
SET send_logs_level = 'error';

SELECT 'without a row policy';
SELECT count(), sum(key) FROM t_dia_row_policy WHERE key < 1000;

CREATE ROW POLICY policy_dia_row_policy ON t_dia_row_policy USING key % 2 = 0 TO ALL;

SELECT 'with a row policy';
SELECT count(), sum(key) FROM t_dia_row_policy WHERE key < 1000;

SYSTEM FLUSH LOGS query_log;
SELECT 'the replicas were asked to analyze the indexes';
SELECT ProfileEvents['DistributedIndexAnalysisScheduledReplicas'] > 0
FROM system.query_log
WHERE current_database = currentDatabase()
    AND event_date >= yesterday() AND event_time >= now() - 600
    AND type = 'QueryFinish'
    AND is_initial_query
    AND query LIKE 'SELECT count(), sum(key) FROM t_dia_row_policy WHERE key < 1000%'
ORDER BY event_time_microseconds;

DROP ROW POLICY policy_dia_row_policy ON t_dia_row_policy;
DROP TABLE t_dia_row_policy;
