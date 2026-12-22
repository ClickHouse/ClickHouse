-- Tags: no-parallel-replicas
-- A sort above a UNION ALL whose branches read the same table is shipped in every branch: the replicas read in order
-- and return their top-N, the initiator merges them.

DROP TABLE IF EXISTS t_pr_stu_sort;

CREATE TABLE t_pr_stu_sort (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 16;
INSERT INTO t_pr_stu_sort SELECT number, number % 7 FROM numbers(10000);

SET enable_parallel_replicas = 1;
SET parallel_replicas_for_non_replicated_merge_tree = 1;
SET max_parallel_replicas = 3;
SET cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET parallel_replicas_plan_based = 1;
SET parallel_replicas_local_plan = 1;
SET automatic_parallel_replicas_mode = 0;

SELECT groupArray(k) FROM (SELECT k FROM (SELECT k FROM t_pr_stu_sort UNION ALL SELECT k FROM t_pr_stu_sort WHERE v = 1) ORDER BY k LIMIT 5);
SELECT groupArray(k) FROM (SELECT k FROM (SELECT k FROM t_pr_stu_sort UNION ALL SELECT k FROM t_pr_stu_sort) ORDER BY k DESC LIMIT 4 OFFSET 3);
SELECT groupArray((v, k)) FROM (SELECT v, k FROM (SELECT v, k FROM t_pr_stu_sort UNION ALL SELECT v, k FROM t_pr_stu_sort) ORDER BY v DESC, k LIMIT 4);
SELECT count(), sum(k), groupArray(k)[1000] FROM (SELECT k FROM (SELECT k FROM t_pr_stu_sort UNION ALL SELECT k FROM t_pr_stu_sort) ORDER BY k);

-- The union must keep the sorted stream of each branch.
SELECT groupArray(k) FROM (SELECT k FROM (SELECT k FROM t_pr_stu_sort UNION ALL SELECT k FROM t_pr_stu_sort) ORDER BY k LIMIT 4) SETTINGS max_streams_for_union_step = 1;
SELECT groupArray(k) = arraySort(groupArray(k)) FROM (SELECT k FROM (SELECT k FROM t_pr_stu_sort UNION ALL SELECT k FROM t_pr_stu_sort) ORDER BY k) SETTINGS max_streams_for_union_step = 1;
SELECT groupArray(k) = arraySort(groupArray(k)) FROM (SELECT k FROM (SELECT k FROM t_pr_stu_sort UNION ALL SELECT k FROM t_pr_stu_sort) ORDER BY k) SETTINGS max_streams_for_union_step_to_max_threads_ratio = 0.01;

SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') AS remote_reads, countIf(explain LIKE '%local top-N%') > 0 AS shipped_top_n
FROM (EXPLAIN SELECT k FROM (SELECT k FROM t_pr_stu_sort UNION ALL SELECT k FROM t_pr_stu_sort) ORDER BY k LIMIT 5);

DROP TABLE t_pr_stu_sort;
