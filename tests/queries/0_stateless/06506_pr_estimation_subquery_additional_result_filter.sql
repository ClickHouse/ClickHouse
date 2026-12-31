-- The filters of an `IN` subquery are collected for the parallel replicas estimation by planning it over dummy tables.
-- That plan must keep the depth of the subquery: planned as the top-level query, it got the `additional_result_filter`
-- of the outer query, whose columns it does not have, and the query failed with `ILLEGAL_TYPE_OF_ARGUMENT`.

DROP TABLE IF EXISTS t_06506;
CREATE TABLE t_06506 (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_06506 SELECT number FROM numbers(100);

SET enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 1;

SELECT dummy FROM system.one SETTINGS additional_result_filter = 'dummy IN (SELECT x FROM t_06506)';
SELECT dummy FROM system.one SETTINGS additional_result_filter = 'dummy NOT IN (SELECT x FROM t_06506)';
SELECT count() AS c FROM t_06506 WHERE x IN (SELECT x FROM t_06506 WHERE x < 10) SETTINGS additional_result_filter = 'c = 10';

DROP TABLE t_06506;
