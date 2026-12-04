-- a recursive CTE plans its reads at execution, so a plan with no read step does not show that the query reads no parts

CREATE TABLE t_cte (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_cte SELECT number, number FROM numbers(100);
CREATE HYPOTHETICAL INDEX i_b ON t_cte (b) TYPE minmax;
CREATE HYPOTHETICAL PROJECTION p_b ON t_cte (SELECT a, b ORDER BY b);

SELECT 'the anchor reads the table';
EXPLAIN WHATIF WITH RECURSIVE r AS (SELECT a FROM t_cte WHERE b < 10 UNION ALL SELECT a + 100 FROM r WHERE a < 100)
SELECT count() FROM r; -- { serverError NOT_IMPLEMENTED }

SELECT 'the recursive step reads the table';
EXPLAIN WHATIF WITH RECURSIVE r AS (SELECT 1::UInt64 AS n UNION ALL SELECT r.n + 1 FROM r, t_cte WHERE t_cte.a = r.n AND t_cte.b < 3)
SELECT count() FROM r; -- { serverError NOT_IMPLEMENTED }

SELECT 'in a subquery';
EXPLAIN WHATIF WITH RECURSIVE r AS (SELECT a FROM t_cte WHERE b < 10 UNION ALL SELECT a + 100 FROM r WHERE a < 100)
SELECT count() FROM (SELECT a FROM r WHERE a > 5); -- { serverError NOT_IMPLEMENTED }

SELECT 'a forced index';
EXPLAIN WHATIF WITH RECURSIVE r AS (SELECT a FROM t_cte WHERE b < 10 UNION ALL SELECT a + 100 FROM r WHERE a < 100)
SELECT count() FROM r SETTINGS force_data_skipping_indices = 'i_b'; -- { serverError NOT_IMPLEMENTED }

SELECT 'a recursive CTE and the table that the plan reads';
SELECT count() FROM
(
    EXPLAIN WHATIF WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3)
    SELECT count() FROM t_cte, r WHERE b < 10
)
WHERE explain LIKE 'Baseline%';
