-- `GROUP BY ... LIMIT` without `ORDER BY` over query-based parallel replicas gets the top-K heap also in a subquery.
-- There the columns of the parallel replicas read are renamed to the table alias of the outer query, and the rename
-- must not hide the read from the optimization.

DROP TABLE IF EXISTS t_top_k_subquery;

CREATE TABLE t_top_k_subquery (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_top_k_subquery SELECT number % 10000, 1 FROM numbers(100000);

SET enable_parallel_replicas = 1, parallel_replicas_plan_based = 0, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, automatic_parallel_replicas_mode = 0,
    enable_group_by_top_k_optimization = 1, query_plan_max_limit_for_top_k_optimization = 0, enable_analyzer = 1;

SELECT countIf(explain LIKE '%Sorting for GROUP BY top-K%')
FROM (EXPLAIN SELECT * FROM (SELECT k, sum(v) AS s FROM t_top_k_subquery GROUP BY k LIMIT 10));

SELECT countIf(explain LIKE '%Sorting for GROUP BY top-K%')
FROM (EXPLAIN SELECT sum(k), sum(s), count() FROM (SELECT k, sum(v) AS s FROM t_top_k_subquery GROUP BY k LIMIT 10));

-- The smallest 10 keys, each with all its rows.
SELECT sum(k), sum(s), count() FROM (SELECT k, sum(v) AS s FROM t_top_k_subquery GROUP BY k LIMIT 10);

DROP TABLE t_top_k_subquery;
