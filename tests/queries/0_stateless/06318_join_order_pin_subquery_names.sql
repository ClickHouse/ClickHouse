-- A subquery without an alias is named in the `Join` line of `EXPLAIN` by the tables that it reads, and relations with
-- the same name get their position among them: `{names_dim}#1`, `{names_dim}#2`. The join order given by
-- `_internal_join_order` uses these names to address each relation, so each of the two orders below joins another
-- copy with `names_fact` first (the first copy computes `max(kind)`, the second `count()`).

-- The `EXPLAIN` shows the number of granules, so the two settings that set the size of a granule are fixed.
CREATE TABLE names_fact (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
CREATE TABLE names_dim (k UInt64, kind UInt8) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO names_fact SELECT number % 100, number FROM numbers(1000);
INSERT INTO names_dim SELECT number, number % 3 FROM numbers(100);

-- The settings keep the plan shape around the forced order: the sides of the joins and the steps around the joins.
SELECT 'The second copy first';
SET param__internal_join_order = '({names_dim}#2 ⋈ names_fact) ⋈ {names_dim}#1';
EXPLAIN keep_logical_steps = 1, description = 1
SELECT count(), sum(m), sum(c) FROM names_fact
    JOIN (SELECT k, max(kind) AS m FROM names_dim GROUP BY k) USING (k)
    JOIN (SELECT k, count() AS c FROM names_dim GROUP BY k) USING (k)
SETTINGS enable_analyzer = 1, query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0,
    query_plan_join_swap_table = 'auto', enable_join_runtime_filters = 0, query_plan_remove_unused_columns = 1, use_statistics = 0,
    enable_parallel_replicas = 0, optimize_aggregation_in_order = 0;

SELECT 'The first copy first';
SET param__internal_join_order = '({names_dim}#1 ⋈ names_fact) ⋈ {names_dim}#2';
EXPLAIN keep_logical_steps = 1, description = 1
SELECT count(), sum(m), sum(c) FROM names_fact
    JOIN (SELECT k, max(kind) AS m FROM names_dim GROUP BY k) USING (k)
    JOIN (SELECT k, count() AS c FROM names_dim GROUP BY k) USING (k)
SETTINGS enable_analyzer = 1, query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0,
    query_plan_join_swap_table = 'auto', enable_join_runtime_filters = 0, query_plan_remove_unused_columns = 1, use_statistics = 0,
    enable_parallel_replicas = 0, optimize_aggregation_in_order = 0;

SELECT count(), sum(m), sum(c) FROM names_fact
    JOIN (SELECT k, max(kind) AS m FROM names_dim GROUP BY k) USING (k)
    JOIN (SELECT k, count() AS c FROM names_dim GROUP BY k) USING (k);

DROP TABLE names_fact;
DROP TABLE names_dim;
