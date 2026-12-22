-- Tags: no-parallel-replicas
-- A UNION ALL whose branches read the same table ships as one fragment, as for different tables: each read of the table
-- is coordinated as its own stream, and the steps above the union run on the replicas.

DROP TABLE IF EXISTS t_pr_stu1;
DROP TABLE IF EXISTS t_pr_stu1_other;

CREATE TABLE t_pr_stu1 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 16;
INSERT INTO t_pr_stu1 SELECT number, number % 7 FROM numbers(10000);
CREATE TABLE t_pr_stu1_other (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_pr_stu1_other SELECT number FROM numbers(100);

SET enable_parallel_replicas = 1;
SET parallel_replicas_for_non_replicated_merge_tree = 1;
SET max_parallel_replicas = 3;
SET cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET parallel_replicas_plan_based = 1;
SET parallel_replicas_local_plan = 1;
SET automatic_parallel_replicas_mode = 0;

SELECT v, count(), sum(k) FROM (SELECT v, k FROM t_pr_stu1 WHERE v = 1 UNION ALL SELECT v, k FROM t_pr_stu1) GROUP BY v ORDER BY v;
SELECT count(), sum(k) FROM (SELECT k FROM t_pr_stu1 UNION ALL SELECT k FROM t_pr_stu1 WHERE k < 100 UNION ALL SELECT k FROM t_pr_stu1 WHERE v = 2);
SELECT groupArray(k) FROM (SELECT k FROM (SELECT k FROM t_pr_stu1 UNION ALL SELECT k FROM t_pr_stu1) ORDER BY k DESC LIMIT 4);

-- The same table on the coordinated side of a join in both branches.
SELECT count(), sum(k) FROM
(
    SELECT a.k AS k FROM t_pr_stu1 AS a INNER JOIN t_pr_stu1_other AS b ON a.k = b.k
    UNION ALL
    SELECT a.k FROM t_pr_stu1 AS a INNER JOIN t_pr_stu1_other AS b ON a.k = b.k
);

-- The aggregation above the union runs on the replicas.
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') AS remote_reads, countIf(explain LIKE 'MergingAggregated%') AS merging_aggregated
FROM (SELECT trimLeft(explain) AS explain FROM (EXPLAIN SELECT count() FROM (SELECT k FROM t_pr_stu1 UNION ALL SELECT k FROM t_pr_stu1)));

-- A table whose own name looks like the name of a read with a suffix is not shipped: a replica would read another table.
DROP TABLE IF EXISTS `t_pr_stu1#read_0123456789abcdef_1`;
CREATE TABLE `t_pr_stu1#read_0123456789abcdef_1` (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO `t_pr_stu1#read_0123456789abcdef_1` SELECT number FROM numbers(10);
SELECT sum(k) FROM `t_pr_stu1#read_0123456789abcdef_1`;
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') AS remote_reads
FROM (EXPLAIN SELECT sum(k) FROM `t_pr_stu1#read_0123456789abcdef_1`);
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') AS remote_reads
FROM (EXPLAIN SELECT sum(k) FROM t_pr_stu1_other);

DROP TABLE `t_pr_stu1#read_0123456789abcdef_1`;
DROP TABLE t_pr_stu1_other;
DROP TABLE t_pr_stu1;
