-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

SET enable_substrait = 1;

DROP TABLE IF EXISTS t_substrait_parallel_replicas;
CREATE TABLE t_substrait_parallel_replicas (k Int64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_substrait_parallel_replicas VALUES (1);

SET enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_non_replicated_merge_tree = 1;

SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_parallel_replicas) SETTINGS parallel_replicas_plan_based = 0;
SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_parallel_replicas) SETTINGS parallel_replicas_plan_based = 1;

DROP TABLE t_substrait_parallel_replicas;
