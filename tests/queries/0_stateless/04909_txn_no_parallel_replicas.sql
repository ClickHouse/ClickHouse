-- Tags: no-random-settings
-- Tag no-random-settings: the test pins a specific parallel-replicas configuration.

-- A parallel read is planned over `StorageDummy`, which does not support transactions, so inside a
-- transaction the planner must not choose parallel replicas. The first check is what makes the second
-- meaningful: without it the test would also pass on a configuration that never picks parallel
-- replicas at all.

DROP TABLE IF EXISTS t_txn_no_pr;

CREATE TABLE t_txn_no_pr (key UInt64) ENGINE = MergeTree ORDER BY key;
INSERT INTO t_txn_no_pr SELECT number FROM numbers(100000);

SET enable_parallel_replicas = 1,
    automatic_parallel_replicas_mode = 0,
    parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'parallel_replicas';

SELECT 'planned_outside_txn', countIf(explain LIKE '%ParallelReplicas%') > 0
FROM (EXPLAIN SELECT sum(key) FROM t_txn_no_pr);

BEGIN TRANSACTION;
SELECT 'planned_inside_txn', countIf(explain LIKE '%ParallelReplicas%') > 0
FROM (EXPLAIN SELECT sum(key) FROM t_txn_no_pr);
SELECT 'reads_correctly_inside_txn', sum(key) FROM t_txn_no_pr;
ROLLBACK;

DROP TABLE t_txn_no_pr;
