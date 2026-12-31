-- Test that a `FULL ALL` join is demoted to `LEFT`, `RIGHT` or `INNER` exactly when the predicate of
-- an enclosing `INNER JOIN` null-rejects the side whose non-matching rows the `FULL` join pads with
-- NULLs, and that the demoted plan returns the same rows as the un-demoted one.
-- Expected behaviour: docs/reference/statements/select/join.mdx, `FULL OUTER JOIN` returns the
-- non-matching rows of both tables, and docs/reference/settings/session-settings/query-plan.mdx,
-- `query_plan_convert_outer_join_to_inner_join_transitively` extends the conversion to the
-- conditions of an enclosing `JOIN`. A demotion is sound only for the rows the enclosing predicate
-- would drop anyway, so the rewrite must never change the result of the query.

SET explain_query_plan_default = 'legacy';
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 0;
SET query_plan_optimize_join_order_limit = 0;
SET enable_parallel_replicas = 0;
SET join_use_nulls = 1;
SET query_plan_convert_outer_join_to_inner_join = 1;
SET query_plan_convert_outer_join_to_inner_join_transitively = 1;

SELECT '-- The FULL join alone: two matching rows, two with a NULL left column, two with a NULL right one.';
SELECT lk, rk FROM (SELECT l.lk AS lk, r.rk AS rk FROM (SELECT number AS lk FROM numbers(4)) AS l FULL JOIN (SELECT number + 2 AS rk FROM numbers(4)) AS r ON l.lk = r.rk) ORDER BY ALL;

SELECT '-- A left key in the enclosing predicate drops the rows padded on the left: FULL becomes LEFT.';
SELECT g.lk, g.rk, o.ok FROM (SELECT l.lk AS lk, r.rk AS rk FROM (SELECT number AS lk FROM numbers(4)) AS l FULL JOIN (SELECT number + 2 AS rk FROM numbers(4)) AS r ON l.lk = r.rk) AS g INNER JOIN (SELECT number AS ok FROM numbers(6)) AS o ON g.lk = o.ok ORDER BY ALL;

SELECT '-- The same rows without the rewrite.';
SELECT g.lk, g.rk, o.ok FROM (SELECT l.lk AS lk, r.rk AS rk FROM (SELECT number AS lk FROM numbers(4)) AS l FULL JOIN (SELECT number + 2 AS rk FROM numbers(4)) AS r ON l.lk = r.rk) AS g INNER JOIN (SELECT number AS ok FROM numbers(6)) AS o ON g.lk = o.ok ORDER BY ALL
SETTINGS query_plan_convert_outer_join_to_inner_join_transitively = 0;

SELECT trim(explain) FROM (
    EXPLAIN PLAN actions = 1
    SELECT g.lk, g.rk, o.ok FROM (SELECT l.lk AS lk, r.rk AS rk FROM (SELECT number AS lk FROM numbers(4)) AS l FULL JOIN (SELECT number + 2 AS rk FROM numbers(4)) AS r ON l.lk = r.rk) AS g INNER JOIN (SELECT number AS ok FROM numbers(6)) AS o ON g.lk = o.ok
) WHERE trim(explain) IN ('Type: INNER', 'Type: LEFT', 'Type: RIGHT', 'Type: FULL');

SELECT '-- A right key in the enclosing predicate drops the rows padded on the right: FULL becomes RIGHT.';
SELECT g.lk, g.rk, o.ok FROM (SELECT l.lk AS lk, r.rk AS rk FROM (SELECT number AS lk FROM numbers(4)) AS l FULL JOIN (SELECT number + 2 AS rk FROM numbers(4)) AS r ON l.lk = r.rk) AS g INNER JOIN (SELECT number AS ok FROM numbers(6)) AS o ON g.rk = o.ok ORDER BY ALL;

SELECT '-- The same rows without the rewrite.';
SELECT g.lk, g.rk, o.ok FROM (SELECT l.lk AS lk, r.rk AS rk FROM (SELECT number AS lk FROM numbers(4)) AS l FULL JOIN (SELECT number + 2 AS rk FROM numbers(4)) AS r ON l.lk = r.rk) AS g INNER JOIN (SELECT number AS ok FROM numbers(6)) AS o ON g.rk = o.ok ORDER BY ALL
SETTINGS query_plan_convert_outer_join_to_inner_join_transitively = 0;

SELECT trim(explain) FROM (
    EXPLAIN PLAN actions = 1
    SELECT g.lk, g.rk, o.ok FROM (SELECT l.lk AS lk, r.rk AS rk FROM (SELECT number AS lk FROM numbers(4)) AS l FULL JOIN (SELECT number + 2 AS rk FROM numbers(4)) AS r ON l.lk = r.rk) AS g INNER JOIN (SELECT number AS ok FROM numbers(6)) AS o ON g.rk = o.ok
) WHERE trim(explain) IN ('Type: INNER', 'Type: LEFT', 'Type: RIGHT', 'Type: FULL');

SELECT '-- A key of each side in the enclosing predicate drops both padded groups: FULL becomes INNER.';
SELECT g.lk, g.rk, o.ok FROM (SELECT l.lk AS lk, r.rk AS rk FROM (SELECT number AS lk FROM numbers(4)) AS l FULL JOIN (SELECT number + 2 AS rk FROM numbers(4)) AS r ON l.lk = r.rk) AS g INNER JOIN (SELECT number AS ok FROM numbers(6)) AS o ON g.lk = o.ok AND g.rk = o.ok ORDER BY ALL;

SELECT '-- The same rows without the rewrite.';
SELECT g.lk, g.rk, o.ok FROM (SELECT l.lk AS lk, r.rk AS rk FROM (SELECT number AS lk FROM numbers(4)) AS l FULL JOIN (SELECT number + 2 AS rk FROM numbers(4)) AS r ON l.lk = r.rk) AS g INNER JOIN (SELECT number AS ok FROM numbers(6)) AS o ON g.lk = o.ok AND g.rk = o.ok ORDER BY ALL
SETTINGS query_plan_convert_outer_join_to_inner_join_transitively = 0;

SELECT trim(explain) FROM (
    EXPLAIN PLAN actions = 1
    SELECT g.lk, g.rk, o.ok FROM (SELECT l.lk AS lk, r.rk AS rk FROM (SELECT number AS lk FROM numbers(4)) AS l FULL JOIN (SELECT number + 2 AS rk FROM numbers(4)) AS r ON l.lk = r.rk) AS g INNER JOIN (SELECT number AS ok FROM numbers(6)) AS o ON g.lk = o.ok AND g.rk = o.ok
) WHERE trim(explain) IN ('Type: INNER', 'Type: LEFT', 'Type: RIGHT', 'Type: FULL');

SELECT '-- An enclosing LEFT JOIN keeps the padded rows, so the FULL join stays FULL.';
SELECT g.lk, g.rk, o.ok FROM (SELECT l.lk AS lk, r.rk AS rk FROM (SELECT number AS lk FROM numbers(4)) AS l FULL JOIN (SELECT number + 2 AS rk FROM numbers(4)) AS r ON l.lk = r.rk) AS g LEFT JOIN (SELECT number + 3 AS ok FROM numbers(2)) AS o ON g.lk = o.ok ORDER BY ALL;

SELECT trim(explain) FROM (
    EXPLAIN PLAN actions = 1
    SELECT g.lk, g.rk, o.ok FROM (SELECT l.lk AS lk, r.rk AS rk FROM (SELECT number AS lk FROM numbers(4)) AS l FULL JOIN (SELECT number + 2 AS rk FROM numbers(4)) AS r ON l.lk = r.rk) AS g LEFT JOIN (SELECT number + 3 AS ok FROM numbers(2)) AS o ON g.lk = o.ok
) WHERE trim(explain) IN ('Type: INNER', 'Type: LEFT', 'Type: RIGHT', 'Type: FULL');
