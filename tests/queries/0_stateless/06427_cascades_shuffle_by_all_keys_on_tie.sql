-- A shuffle by one of the keys costs the same as a shuffle by all of them. The planner takes all keys: one key can have
-- only a few values, or one very frequent value, and then a few nodes get most of the rows.

DROP TABLE IF EXISTS t_shuffle_tie;
CREATE TABLE t_shuffle_tie (a UInt64, b UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '';
INSERT INTO t_shuffle_tie SELECT number, number % 2, number FROM numbers(1000);

SET explain_query_plan_default = 'legacy';
SET make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_execute_locally = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, max_rows_to_group_by = 0;
SET query_plan_enable_optimizations = 1, optimize_read_in_order = 0, optimize_aggregation_in_order = 0;
-- Only a shuffle of the input rows has the choice between the keys.
SET distributed_plan_force_shuffle_aggregation = 1;
-- In ClickHouse Cloud a scan on shared storage is replaced by `ReadFromMergeTreeAtWorker`.
SET distributed_plan_prefer_replicas_over_workers = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET param__internal_join_table_stat_hints = '{"t_shuffle_tie": {"cardinality": 100000000, "distinct_keys": {"a": 50000000, "b": 50000000}}}';

SELECT '-- both keys, in any order of the keys';
EXPLAIN fragments = 1 SELECT a, b, sum(v) FROM t_shuffle_tie GROUP BY a, b;
EXPLAIN fragments = 1 SELECT a, b, sum(v) FROM t_shuffle_tie GROUP BY b, a;

SELECT '-- one key, because the second aggregation then needs no shuffle';
EXPLAIN fragments = 1 SELECT b, max(s) FROM (SELECT a, b, sum(v) AS s FROM t_shuffle_tie GROUP BY a, b) GROUP BY b;

SELECT b, count(), sum(s) FROM (SELECT a, b, sum(v) AS s FROM t_shuffle_tie GROUP BY a, b) GROUP BY b ORDER BY b;

DROP TABLE t_shuffle_tie;
