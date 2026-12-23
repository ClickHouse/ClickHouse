-- Tags: no-fasttest
-- Plan-based parallel replicas ship an `IN (subquery)` set as its subquery plan, and the plan of a set nested in it with
-- it. Both plans are consumed to build the sets on the initiator before the plan fragment is serialized, so the fragment
-- has to ship copies of them. `v` is not in the key, so the outer set is shipped as its plan, not as its values.

DROP TABLE IF EXISTS t_06315;

CREATE TABLE t_06315 (k Int64, v Int64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_06315 SELECT number, number % 1000 FROM numbers(20000);

SET enable_parallel_replicas = 1;
SET parallel_replicas_for_non_replicated_merge_tree = 1;
SET max_parallel_replicas = 3;
SET cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET parallel_replicas_plan_based = 1;
SET automatic_parallel_replicas_mode = 0;
SET parallel_replicas_min_number_of_rows_per_replica = 0;

SELECT count() FROM t_06315 WHERE v IN (SELECT number FROM numbers(1000) WHERE number IN (SELECT number * 2 FROM numbers(500)));
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') > 0 FROM (EXPLAIN optimize = 1, description = 0
    SELECT count() FROM t_06315 WHERE v IN (SELECT number FROM numbers(1000) WHERE number IN (SELECT number * 2 FROM numbers(500))));

DROP TABLE t_06315;
