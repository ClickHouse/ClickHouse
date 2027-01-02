-- The functions over time series tags share the tags collector of the query context, so plan-based parallel replicas keep
-- a query that uses them local, including when it reads a `SQL SECURITY DEFINER` view, whose body has its own query
-- context: https://github.com/ClickHouse/ClickHouse/issues/136310

DROP VIEW IF EXISTS v_06186;
DROP TABLE IF EXISTS t_06186;
CREATE TABLE t_06186 (id UInt64, k String) ENGINE = MergeTree ORDER BY id;
SYSTEM STOP MERGES t_06186;
INSERT INTO t_06186 VALUES (1, 'a');
INSERT INTO t_06186 VALUES (2, 'b');
INSERT INTO t_06186 VALUES (3, 'c');
INSERT INTO t_06186 VALUES (4, 'd');
INSERT INTO t_06186 VALUES (5, 'e');
INSERT INTO t_06186 VALUES (6, 'f');
CREATE VIEW v_06186 DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT id, k FROM t_06186;

SET enable_analyzer = 1, enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0;
-- Without the local plan every read goes to a remote replica.
SET parallel_replicas_local_plan = 0;

SELECT uniqExact(timeSeriesTagsToGroup([('k', k)])) FROM v_06186;
SELECT timeSeriesIdToTags(sid) AS t FROM (SELECT timeSeriesStoreTags(id, [('k', k)]) AS sid FROM v_06186 GROUP BY sid) ORDER BY toString(t);

DROP VIEW v_06186;
DROP TABLE t_06186;
