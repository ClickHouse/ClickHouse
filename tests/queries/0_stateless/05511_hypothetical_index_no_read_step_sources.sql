-- with no read step in the plan, EXPLAIN WHATIF finds the table only when the query reads one MergeTree table, as the plan does

DROP TABLE IF EXISTS t_empty;
DROP TABLE IF EXISTS t_other;
DROP TABLE IF EXISTS t_full;
CREATE TABLE t_empty (a UInt64, arr Array(UInt64)) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_other (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_full (a UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_full VALUES (1);
CREATE HYPOTHETICAL INDEX i_a ON t_empty (a) TYPE minmax;
CREATE HYPOTHETICAL INDEX i_full ON t_full (a) TYPE minmax;

SELECT 'one table';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_empty WHERE a = 1) WHERE explain LIKE '  reason:%';

SELECT 'ARRAY JOIN';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a, x FROM t_empty ARRAY JOIN arr AS x WHERE a = 1) WHERE explain LIKE '  reason:%';

SELECT 'a random order';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_empty WHERE a = 1 SETTINGS inject_random_order_for_select_without_order_by = 1) WHERE explain LIKE '  reason:%';

SELECT 'a subquery';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM (SELECT a FROM t_empty) WHERE a = 1) WHERE explain LIKE '  reason:%';

SELECT 'a join with a table function';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_empty, numbers(10) WHERE a = 1) WHERE explain LIKE '  reason:%';

SELECT 'a union with a constant';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_empty WHERE a = 1 UNION ALL SELECT 1) WHERE explain LIKE '  reason:%';

SELECT 'a union of two tables';
EXPLAIN WHATIF SELECT a FROM t_empty WHERE a = 1 UNION ALL SELECT a FROM t_other WHERE a = 1; -- { serverError NOT_IMPLEMENTED }

SELECT 'a join of two tables';
EXPLAIN WHATIF SELECT t_empty.a FROM t_empty JOIN t_other ON t_empty.a = t_other.a WHERE t_empty.a = 1; -- { serverError NOT_IMPLEMENTED }

SELECT 'a table function';
EXPLAIN WHATIF SELECT number FROM numbers(10) WHERE number = 1; -- { serverError NOT_IMPLEMENTED }

SELECT 'no FROM';
EXPLAIN WHATIF SELECT 1; -- { serverError NOT_IMPLEMENTED }

SELECT 'a recursive CTE';
EXPLAIN WHATIF WITH RECURSIVE r AS (SELECT a FROM t_full UNION ALL SELECT a + 1 FROM r WHERE a < 3) SELECT a FROM r; -- { serverError NOT_IMPLEMENTED }

SELECT 'a recursive CTE with a forced index';
EXPLAIN WHATIF WITH RECURSIVE r AS (SELECT a FROM t_full WHERE a = 1 UNION ALL SELECT a + 1 FROM r WHERE a < 3) SELECT a FROM r SETTINGS force_data_skipping_indices = 'i_full'; -- { serverError NOT_IMPLEMENTED }

SELECT 'a recursive CTE in a subquery';
EXPLAIN WHATIF SELECT a FROM (WITH RECURSIVE r AS (SELECT a FROM t_full UNION ALL SELECT a + 1 FROM r WHERE a < 3) SELECT a FROM r) WHERE a = 1; -- { serverError NOT_IMPLEMENTED }

SELECT 'a recursive CTE in an IN subquery';
EXPLAIN WHATIF SELECT a FROM t_empty WHERE a IN (WITH RECURSIVE r AS (SELECT a FROM t_full UNION ALL SELECT a + 1 FROM r WHERE a < 3) SELECT a FROM r); -- { serverError NOT_IMPLEMENTED }

SELECT 'a recursive CTE in a view table function';
EXPLAIN WHATIF SELECT a FROM view(WITH RECURSIVE r AS (SELECT a FROM t_full UNION ALL SELECT a + 1 FROM r WHERE a < 3) SELECT a FROM r) UNION ALL SELECT a FROM t_empty; -- { serverError NOT_IMPLEMENTED }

SET enable_materialized_cte = 1;
SELECT 'a recursive CTE in a materialized CTE';
EXPLAIN WHATIF WITH m AS MATERIALIZED (WITH RECURSIVE r AS (SELECT a FROM t_full UNION ALL SELECT a + 1 FROM r WHERE a < 3) SELECT a FROM r) SELECT m1.a FROM m AS m1 JOIN m AS m2 USING (a) UNION ALL SELECT a FROM t_empty; -- { serverError NOT_IMPLEMENTED }

DROP TABLE t_empty;
DROP TABLE t_other;
DROP TABLE t_full;
