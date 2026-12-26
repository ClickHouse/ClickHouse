-- A join order given by `_internal_join_order` for a join graph with an outer or semi join whose other side has two
-- tables. Only the search with the conflict detector may reorder such a graph: it builds only the joins of the given
-- order, and the conflict detector allows each of them and gives its kind, or refuses the order.

CREATE TABLE cd_a (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192;
CREATE TABLE cd_b (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192;
CREATE TABLE cd_c (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192;
CREATE TABLE cd_d (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192;
INSERT INTO cd_a SELECT number FROM numbers(100);
INSERT INTO cd_b SELECT number, number FROM numbers(50);
INSERT INTO cd_c SELECT number, number FROM numbers(25);
INSERT INTO cd_d SELECT number FROM numbers(80);

-- The four tables of each query make one join graph only with these settings: otherwise there is no semi join (`EXISTS`
-- runs as a scalar subquery, or stays an `ANY` join), or the subquery is not merged into the graph (a limit on the size of
-- a join, or columns of the same name on both sides that are not removed).
SET enable_analyzer = 1, query_plan_optimize_join_order_conflict_detector = 'c', query_plan_optimize_join_order_limit = 10,
    execute_exists_as_scalar_subquery = 0, query_plan_convert_any_join_to_semi_or_anti_join = 1, max_rows_in_join = 0,
    max_bytes_in_join = 0, query_plan_remove_unused_columns = 1;

SELECT 'LEFT JOIN, the outer join first';
SET param__internal_join_order = '(cd_a ⋈ (cd_b ⋈ cd_c)) ⋈ cd_d';
-- The settings keep the plan shape around the forced order: the sides of the joins and the steps around the joins.
EXPLAIN keep_logical_steps = 1, description = 1
SELECT count(), sum(bc.bv), sum(bc.cv)
FROM cd_a LEFT JOIN (SELECT cd_b.k AS k, cd_b.v AS bv, cd_c.v AS cv FROM cd_b JOIN cd_c ON cd_b.k = cd_c.k) AS bc ON cd_a.k = bc.k
JOIN cd_d ON cd_a.k = cd_d.k
SETTINGS query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'auto', enable_join_runtime_filters = 0,
    use_statistics = 0, enable_parallel_replicas = 0;
SELECT count(), sum(bc.bv), sum(bc.cv)
FROM cd_a LEFT JOIN (SELECT cd_b.k AS k, cd_b.v AS bv, cd_c.v AS cv FROM cd_b JOIN cd_c ON cd_b.k = cd_c.k) AS bc ON cd_a.k = bc.k
JOIN cd_d ON cd_a.k = cd_d.k;

SELECT 'LEFT JOIN, the outer join before the inner join of its side';
SET param__internal_join_order = '((cd_a ⋈ cd_b) ⋈ cd_c) ⋈ cd_d';
SELECT count(), sum(bc.bv), sum(bc.cv)
FROM cd_a LEFT JOIN (SELECT cd_b.k AS k, cd_b.v AS bv, cd_c.v AS cv FROM cd_b JOIN cd_c ON cd_b.k = cd_c.k) AS bc ON cd_a.k = bc.k
JOIN cd_d ON cd_a.k = cd_d.k; -- { serverError BAD_ARGUMENTS }

SELECT 'Semi join, after the inner join';
SET param__internal_join_order = '(cd_a ⋈ cd_d) ⋈ (cd_b ⋈ cd_c)';
EXPLAIN keep_logical_steps = 1, description = 1
SELECT count(), sum(cd_a.k)
FROM cd_a JOIN cd_d ON cd_a.k = cd_d.k
WHERE EXISTS (SELECT 1 FROM cd_b JOIN cd_c ON cd_b.k = cd_c.k WHERE cd_b.k = cd_a.k)
SETTINGS query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'auto', enable_join_runtime_filters = 0,
    use_statistics = 0, enable_parallel_replicas = 0;
SELECT count(), sum(cd_a.k)
FROM cd_a JOIN cd_d ON cd_a.k = cd_d.k
WHERE EXISTS (SELECT 1 FROM cd_b JOIN cd_c ON cd_b.k = cd_c.k WHERE cd_b.k = cd_a.k);

SELECT 'Semi join, before the inner join of its side';
SET param__internal_join_order = '((cd_a ⋈ cd_b) ⋈ cd_c) ⋈ cd_d';
SELECT count(), sum(cd_a.k)
FROM cd_a JOIN cd_d ON cd_a.k = cd_d.k
WHERE EXISTS (SELECT 1 FROM cd_b JOIN cd_c ON cd_b.k = cd_c.k WHERE cd_b.k = cd_a.k); -- { serverError BAD_ARGUMENTS }

-- With a limit on the size of a join the semi join stays out of the graph, so no graph can be built in the given order.
-- The order names all tables of the graphs, so `JoinOrderPinsNotApplied` counts them and the search chooses their order.
SELECT 'Semi join, outside the join graph';
SET param__internal_join_order = '((cd_a ⋈ cd_b) ⋈ cd_c) ⋈ cd_d';
SELECT count(), sum(cd_a.k)
FROM cd_a JOIN cd_d ON cd_a.k = cd_d.k
WHERE EXISTS (SELECT 1 FROM cd_b JOIN cd_c ON cd_b.k = cd_c.k WHERE cd_b.k = cd_a.k)
SETTINGS max_rows_in_join = 1000000000, log_comment = '06319_not_applied', send_logs_level = 'error';
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['JoinOrderPinsNotApplied'] > 0, ProfileEvents['JoinOrderPinsApplied']
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '06319_not_applied' AND type = 'QueryFinish';

SELECT 'Without a pin';
SET param__internal_join_order = '';
SELECT count(), sum(bc.bv), sum(bc.cv)
FROM cd_a LEFT JOIN (SELECT cd_b.k AS k, cd_b.v AS bv, cd_c.v AS cv FROM cd_b JOIN cd_c ON cd_b.k = cd_c.k) AS bc ON cd_a.k = bc.k
JOIN cd_d ON cd_a.k = cd_d.k;
SELECT count(), sum(cd_a.k)
FROM cd_a JOIN cd_d ON cd_a.k = cd_d.k
WHERE EXISTS (SELECT 1 FROM cd_b JOIN cd_c ON cd_b.k = cd_c.k WHERE cd_b.k = cd_a.k);

DROP TABLE cd_a;
DROP TABLE cd_b;
DROP TABLE cd_c;
DROP TABLE cd_d;
