SET use_statistics = 1, materialize_statistics_on_insert = 1,
    enable_parallel_replicas = 0, join_algorithm = 'hash',
    query_plan_join_swap_table = 'auto', query_plan_optimize_join_order_limit = 10,
    query_plan_optimize_join_order_randomize = 0, query_plan_filter_push_down = 0,
    optimize_trivial_count_query = 0, explain_query_plan_default = 'pretty',
    empty_result_for_aggregation_by_empty_set = 0;

DROP TABLE IF EXISTS global_agg_input, global_agg_join;
CREATE TABLE global_agg_input (k UInt64 STATISTICS(basic, uniq))
ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '';
CREATE TABLE global_agg_join (k UInt64)
ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '';
INSERT INTO global_agg_input SELECT number FROM numbers(100);
INSERT INTO global_agg_join SELECT number FROM numbers(1000);

SELECT count()
FROM (SELECT count() AS c, any(k) AS a FROM global_agg_input WHERE k > 1000);

SELECT extract(explain, 's\\[(?:[a-z_]+~)?([0-9]+)\\]') AS estimated_rows
FROM
(
    EXPLAIN PLAN
    SELECT *
    FROM (SELECT count() AS c, any(k) AS a FROM global_agg_input WHERE k > 1000) AS s
    INNER JOIN global_agg_join AS j ON s.c = j.k
)
WHERE explain LIKE '%⋈%';

-- With this setting, even a global aggregation returns no rows for empty input.
SET empty_result_for_aggregation_by_empty_set = 1;

SELECT extract(explain, 's\\[(?:[a-z_]+~)?([0-9]+)\\]') AS estimated_rows
FROM
(
    EXPLAIN PLAN
    SELECT *
    FROM (SELECT count() AS c, any(k) AS a FROM global_agg_input WHERE k > 1000) AS s
    INNER JOIN global_agg_join AS j ON s.c = j.k
)
WHERE explain LIKE '%⋈%';

-- Grouped aggregation still has no groups on empty input.
SET empty_result_for_aggregation_by_empty_set = 0;

SELECT count()
FROM (SELECT k, count() AS c FROM global_agg_input WHERE k > 1000 GROUP BY k);

SELECT extract(explain, 's\\[(?:[a-z_]+~)?([0-9]+)\\]') AS estimated_rows
FROM
(
    EXPLAIN PLAN
    SELECT *
    FROM (SELECT k, count() AS c FROM global_agg_input WHERE k > 1000 GROUP BY k) AS s
    INNER JOIN global_agg_join AS j ON s.k = j.k
)
WHERE explain LIKE '%⋈%';

DROP TABLE global_agg_input, global_agg_join;
