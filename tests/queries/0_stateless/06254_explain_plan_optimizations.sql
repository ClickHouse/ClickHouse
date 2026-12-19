-- The `optimizations` option of `EXPLAIN PLAN` applies only the first N query plan optimizations
-- and shows the plan as they left it, without the later passes of the plan optimization.

SET enable_analyzer = 1;
SET explain_query_plan_default = 'legacy';
SET query_plan_max_optimizations_to_apply = 10000;

SELECT '-- 0 shows the same plan as optimize = 0';
SELECT
    (SELECT groupArray(explain) FROM (EXPLAIN optimizations = 0 SELECT k, c FROM (SELECT number % 10 AS k, count() AS c FROM numbers(1000) GROUP BY k) WHERE k = 3))
    = (SELECT groupArray(explain) FROM (EXPLAIN optimize = 0 SELECT k, c FROM (SELECT number % 10 AS k, count() AS c FROM numbers(1000) GROUP BY k) WHERE k = 3));

SELECT '-- 1 merges one pair of expressions';
EXPLAIN optimizations = 1 SELECT k, c FROM (SELECT number % 10 AS k, count() AS c FROM numbers(1000) GROUP BY k) WHERE k = 3;

SELECT '-- more than needed shows the fully optimized plan';
SELECT
    (SELECT groupArray(explain) FROM (EXPLAIN optimizations = 1000 SELECT k, c FROM (SELECT number % 10 AS k, count() AS c FROM numbers(1000) GROUP BY k) WHERE k = 3))
    = (SELECT groupArray(explain) FROM (EXPLAIN SELECT k, c FROM (SELECT number % 10 AS k, count() AS c FROM numbers(1000) GROUP BY k) WHERE k = 3));

SELECT '-- the join needs 5: at 5 it stays logical, at 6 the later passes make it physical';
SELECT countIf(explain LIKE '%JoinLogical%')
FROM (EXPLAIN optimizations = 5 SELECT a.number, b.number FROM numbers(10) AS a INNER JOIN numbers(10) AS b ON a.number = b.number WHERE b.number > 5);
SELECT
    (SELECT groupArray(explain) FROM (EXPLAIN optimizations = 6 SELECT a.number, b.number FROM numbers(10) AS a INNER JOIN numbers(10) AS b ON a.number = b.number WHERE b.number > 5))
    = (SELECT groupArray(explain) FROM (EXPLAIN SELECT a.number, b.number FROM numbers(10) AS a INNER JOIN numbers(10) AS b ON a.number = b.number WHERE b.number > 5));

SELECT '-- the removal of redundant sortings counts as one optimization';
-- 1 removes the sorting and merges no expression; without the removal, 1 merges a pair of expressions
SELECT
    (SELECT countIf(explain LIKE '%Sorting%') FROM (EXPLAIN optimizations = 0 SELECT sum(number) FROM (SELECT number FROM numbers(10) ORDER BY number))),
    (SELECT countIf(explain LIKE '%Sorting%') FROM (EXPLAIN optimizations = 1 SELECT sum(number) FROM (SELECT number FROM numbers(10) ORDER BY number))),
    (SELECT countIf(explain LIKE '%Expression%') FROM (EXPLAIN optimizations = 1 SELECT sum(number) FROM (SELECT number FROM numbers(10) ORDER BY number)))
        = (SELECT countIf(explain LIKE '%Expression%') FROM (EXPLAIN optimizations = 0 SELECT sum(number) FROM (SELECT number FROM numbers(10) ORDER BY number)));
SELECT
    (SELECT countIf(explain LIKE '%Expression%') FROM (EXPLAIN optimizations = 1 SELECT sum(number) FROM (SELECT number FROM numbers(10) ORDER BY number)
        SETTINGS query_plan_remove_redundant_sorting = 0))
    < (SELECT countIf(explain LIKE '%Expression%') FROM (EXPLAIN optimizations = 0 SELECT sum(number) FROM (SELECT number FROM numbers(10) ORDER BY number)
        SETTINGS query_plan_remove_redundant_sorting = 0));

SELECT '-- the setting alone keeps the later passes, which make the join physical';
SELECT countIf(explain LIKE '%JoinLogical%')
FROM (EXPLAIN SELECT a.number, b.number FROM numbers(10) AS a INNER JOIN numbers(10) AS b ON a.number = b.number WHERE b.number > 5 SETTINGS query_plan_max_optimizations_to_apply = 1);

SELECT '-- the option overrides the setting';
SELECT
    (SELECT groupArray(explain) FROM (EXPLAIN optimizations = 1000 SELECT k, c FROM (SELECT number % 10 AS k, count() AS c FROM numbers(1000) GROUP BY k) WHERE k = 3
        SETTINGS query_plan_max_optimizations_to_apply = 1))
    = (SELECT groupArray(explain) FROM (EXPLAIN SELECT k, c FROM (SELECT number % 10 AS k, count() AS c FROM numbers(1000) GROUP BY k) WHERE k = 3));

SELECT '-- at the limit, the sets of IN are not built yet';
SELECT countIf(explain LIKE '%DelayedCreatingSets%')
FROM (EXPLAIN optimizations = 1 SELECT number FROM numbers(10) WHERE number IN (SELECT number FROM numbers(3)));
SELECT countIf(explain LIKE '%DelayedCreatingSets%')
FROM (EXPLAIN optimizations = 1000 SELECT number FROM numbers(10) WHERE number IN (SELECT number FROM numbers(3)));

SELECT '-- the option does not reach the plans optimized with the settings of the context';
-- With the setting `query_plan_max_optimizations_to_apply` at some of these values instead, both queries throw TOO_MANY_QUERY_PLAN_OPTIMIZATIONS.
DROP TABLE IF EXISTS t_explain_plan_optimizations_merge;
DROP TABLE IF EXISTS t_explain_plan_optimizations;
CREATE TABLE t_explain_plan_optimizations (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_explain_plan_optimizations SELECT number, number FROM numbers(100);
CREATE TABLE t_explain_plan_optimizations_merge (k UInt64, v UInt64) ENGINE = Merge(currentDatabase(), '^t_explain_plan_optimizations$');
SELECT 1, count() > 0
FROM (EXPLAIN optimizations = 1 SELECT v FROM t_explain_plan_optimizations
    WHERE k IN (SELECT a.number FROM numbers(5) AS a JOIN numbers(5) AS b ON a.number = b.number WHERE b.number > 1));
SELECT 2, count() > 0
FROM (EXPLAIN optimizations = 2 SELECT v FROM t_explain_plan_optimizations
    WHERE k IN (SELECT a.number FROM numbers(5) AS a JOIN numbers(5) AS b ON a.number = b.number WHERE b.number > 1));
SELECT 3, count() > 0
FROM (EXPLAIN optimizations = 3 SELECT v FROM t_explain_plan_optimizations
    WHERE k IN (SELECT a.number FROM numbers(5) AS a JOIN numbers(5) AS b ON a.number = b.number WHERE b.number > 1));
SELECT 4, count() > 0
FROM (EXPLAIN optimizations = 4 SELECT v FROM t_explain_plan_optimizations
    WHERE k IN (SELECT a.number FROM numbers(5) AS a JOIN numbers(5) AS b ON a.number = b.number WHERE b.number > 1));
SELECT 5, count() > 0
FROM (EXPLAIN optimizations = 5 SELECT v FROM t_explain_plan_optimizations
    WHERE k IN (SELECT a.number FROM numbers(5) AS a JOIN numbers(5) AS b ON a.number = b.number WHERE b.number > 1));
SELECT 1, count() > 0 FROM (EXPLAIN optimizations = 1 SELECT v FROM t_explain_plan_optimizations_merge WHERE k > 5);
SELECT 2, count() > 0 FROM (EXPLAIN optimizations = 2 SELECT v FROM t_explain_plan_optimizations_merge WHERE k > 5);
SELECT 3, count() > 0 FROM (EXPLAIN optimizations = 3 SELECT v FROM t_explain_plan_optimizations_merge WHERE k > 5);
SELECT 4, count() > 0 FROM (EXPLAIN optimizations = 4 SELECT v FROM t_explain_plan_optimizations_merge WHERE k > 5);
SELECT 5, count() > 0 FROM (EXPLAIN optimizations = 5 SELECT v FROM t_explain_plan_optimizations_merge WHERE k > 5);
DROP TABLE t_explain_plan_optimizations_merge;
DROP TABLE t_explain_plan_optimizations;

SELECT '-- the plans of materialized CTEs are fully optimized, as another CTE may run them while it is optimized';
DROP TABLE IF EXISTS t_explain_plan_optimizations_cte;
CREATE TABLE t_explain_plan_optimizations_cte (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_explain_plan_optimizations_cte SELECT number, number FROM numbers(10);
-- The set of `k IN` is built by the analysis of the primary key.
SELECT count() > 0 FROM (EXPLAIN optimizations = 3
    WITH c AS MATERIALIZED (SELECT a.number AS k FROM numbers(10) AS a JOIN numbers(10) AS b ON a.number = b.number WHERE b.number > 5),
    r AS MATERIALIZED (SELECT k FROM t_explain_plan_optimizations_cte WHERE k IN (SELECT k FROM c))
    SELECT * FROM r AS x, r AS y)
SETTINGS enable_materialized_cte = 1;
-- The set of `v IN` is built when the condition is moved to PREWHERE.
SELECT count() > 0 FROM (EXPLAIN optimizations = 3
    WITH c AS MATERIALIZED (SELECT a.number AS k FROM numbers(10) AS a JOIN numbers(10) AS b ON a.number = b.number WHERE b.number > 5),
    r AS MATERIALIZED (SELECT k FROM t_explain_plan_optimizations_cte WHERE v IN (SELECT k FROM c))
    SELECT * FROM r AS x, r AS y)
SETTINGS enable_materialized_cte = 1, use_index_for_in_with_subqueries = 0, optimize_move_to_prewhere = 1;
DROP TABLE t_explain_plan_optimizations_cte;

SELECT '-- other options are allowed';
SELECT count() FROM (EXPLAIN json = 1, optimizations = 1 SELECT k, c FROM (SELECT number % 10 AS k, count() AS c FROM numbers(1000) GROUP BY k) WHERE k = 3);

EXPLAIN optimize = 0, optimizations = 1 SELECT 1; -- { serverError BAD_ARGUMENTS }
EXPLAIN fragments = 1, optimizations = 1 SELECT 1; -- { serverError NOT_IMPLEMENTED }
EXPLAIN tree = 1, optimizations = 1 SELECT 1; -- { serverError NOT_IMPLEMENTED }
EXPLAIN distributed = 1, optimizations = 1 SELECT 1; -- { serverError NOT_IMPLEMENTED }
EXPLAIN optimizations = -1 SELECT 1; -- { serverError INVALID_SETTING_VALUE }
EXPLAIN ESTIMATE optimizations = 1 SELECT 1; -- { serverError NOT_IMPLEMENTED }
