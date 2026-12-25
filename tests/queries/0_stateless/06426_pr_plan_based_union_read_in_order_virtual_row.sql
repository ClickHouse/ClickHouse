-- Tags: no-random-merge-tree-settings

-- A follower which skips the index analysis bounds its virtual rows by the ranges the initiator selected,
-- so the merge of a union read in order does not read a branch which starts past the limit.

DROP TABLE IF EXISTS t_pr_union_vrow_1;
DROP TABLE IF EXISTS t_pr_union_vrow_2;

-- No implicit min-max index: with it, the read takes the skip-index top-K path and is not distributed.
CREATE TABLE t_pr_union_vrow_1 (k UInt64, v UInt8) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1024, add_minmax_index_for_numeric_columns = 0;
CREATE TABLE t_pr_union_vrow_2 (k UInt64, v UInt8) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1024, add_minmax_index_for_numeric_columns = 0;

INSERT INTO t_pr_union_vrow_1 SELECT number, 0 FROM numbers(200000);
INSERT INTO t_pr_union_vrow_2 SELECT number, number = 199999 FROM numbers(200000);

SET enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1,
    optimize_read_in_order = 1, read_in_order_use_virtual_row = 1, use_query_condition_cache = 0, max_threads = 1,
    -- Small tasks, so every replica gets rows of the first branch: a replica without them has to read the second one.
    merge_tree_min_rows_for_concurrent_read = 8192, merge_tree_min_bytes_for_concurrent_read = 0;

SELECT k FROM
(
    SELECT k FROM t_pr_union_vrow_1 WHERE k < 100000
    UNION ALL
    SELECT k FROM t_pr_union_vrow_2 WHERE k >= 100000 AND v = 1
)
ORDER BY k LIMIT 3
SETTINGS log_comment = '06426_asc';

SELECT k FROM
(
    SELECT k FROM t_pr_union_vrow_1 WHERE k >= 100000
    UNION ALL
    SELECT k FROM t_pr_union_vrow_2 WHERE k < 100000 AND v = 1
)
ORDER BY k DESC LIMIT 3
SETTINGS log_comment = '06426_desc';

SYSTEM FLUSH LOGS query_log;

-- Without the bound, the followers read the second branch up to its only matching row: 100000 rows.
SELECT log_comment, read_rows < 20000
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND is_initial_query AND log_comment IN ('06426_asc', '06426_desc')
ORDER BY log_comment;

DROP TABLE t_pr_union_vrow_1;
DROP TABLE t_pr_union_vrow_2;
