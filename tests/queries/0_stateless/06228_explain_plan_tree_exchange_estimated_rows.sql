-- `EXPLAIN PLAN tree = 1` writes the estimated number of rows a producer fragment sends under the label of its
-- exchange, as `~<N> rows`. See `docs/reference/statements/explain.mdx`, the `tree` option of `EXPLAIN PLAN`
-- ("With `estimates` = 1, the label of an exchange also shows the estimated number of rows the producer sends
-- (`~<N> rows`)") and its `json` option, which spells out the second condition: the estimate is shown "with
-- `estimates` = 1 when the planner has an estimate". Only the cost-based optimizer puts row estimates on the
-- nodes of a plan, so without it the label is absent even with `estimates` = 1.
-- The queries below are only explained, never executed.

-- The outer queries read the plan text through `viewExplain`, which distributed planning rejects: they stay local
-- and each explained query turns distributed planning on in its own `SETTINGS` clause.
SET make_distributed_plan = 0;
SET enable_cascades_optimizer = 0;
SET explain_query_plan_default = 'legacy';
-- A query over workers is planned for a fixed cluster size, and it is planned here, never executed.
SET distributed_plan_execute_locally = 1;
SET enable_parallel_replicas = 0;
SET param__internal_cascades_cluster_node_count = 4;
-- In ClickHouse Cloud a scan on shared storage is replaced by `ReadFromMergeTreeAtWorker`.
SET distributed_plan_prefer_replicas_over_workers = 1;
-- Distributed aggregation cannot enforce a global `max_rows_to_group_by`, so pin it to 0.
SET max_rows_to_group_by = 0;
-- The test harness randomizes these, and each of them can change the plan the optimizer picks.
SET use_statistics = 0;
SET materialize_statistics_on_insert = 0;
SET use_hash_table_stats_for_join_reordering = 0;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_optimize_join_order_limit = 10;
SET optimize_trivial_count_query = 0;
SET optimize_use_projections = 0;
SET optimize_use_implicit_projections = 0;
SET optimize_aggregation_in_order = 0;
SET distributed_aggregation_memory_efficient = 1;
SET enable_memory_bound_merging_of_aggregation_results = 0;
SET enable_join_runtime_filters = 0;

DROP TABLE IF EXISTS t_est_rows;
-- The row estimates come from the pinned table statistics below, not from the data: a table that looks large is
-- worth distributing, and `distinct_keys` fixes the number of groups the producer of the exchange sends.
CREATE TABLE t_est_rows (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO t_est_rows SELECT number % 1000, number FROM numbers(10000);
SET param__internal_join_table_stat_hints =
    '{"t_est_rows": {"cardinality": 100000000, "avg_row_bytes": 12, "distinct_keys": {"k": 1000}}}';

SELECT '-- no cost-based optimizer: the planner has no estimate, so no exchange is labelled';
SELECT sum(countMatches(explain, '~[0-9]+ rows')) AS labelled_exchanges,
       countIf(match(explain, '^\\s+exchange_[0-9]+: ')) > 0 AS query_is_distributed
FROM (EXPLAIN tree = 1, estimates = 1 SELECT k, count() FROM t_est_rows GROUP BY k
      SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 0);

SELECT '-- with the cost-based optimizer every exchange carries the estimate of its producer';
SELECT sum(countMatches(explain, '~[0-9]+ rows')) = countIf(match(explain, '^\\s+exchange_[0-9]+: ')) AS all_labelled,
       countIf(match(explain, '^\\s+exchange_[0-9]+: ')) > 0 AS query_is_distributed
FROM (EXPLAIN tree = 1, estimates = 1 SELECT k, count() FROM t_est_rows GROUP BY k
      SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1);

SELECT '-- the label is the number of rows the producer sends: the 1000 groups of the pinned statistics';
SELECT arraySort(groupUniqArray(toUInt64(extract(explain, '~([0-9]+) rows')))) AS estimated_rows
FROM (EXPLAIN tree = 1, estimates = 1 SELECT k, count() FROM t_est_rows GROUP BY k
      SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1)
WHERE match(explain, '~[0-9]+ rows');

SELECT '-- estimates = 0 drops the label from the same plan';
SELECT sum(countMatches(explain, '~[0-9]+ rows')) AS labelled_exchanges,
       countIf(match(explain, '^\\s+exchange_[0-9]+: ')) > 0 AS query_is_distributed
FROM (EXPLAIN tree = 1, estimates = 0 SELECT k, count() FROM t_est_rows GROUP BY k
      SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1);

DROP TABLE t_est_rows;
