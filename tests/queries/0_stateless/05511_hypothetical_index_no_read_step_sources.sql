-- with no read step in the plan, EXPLAIN WHATIF finds the table only when the query reads one MergeTree table, as the plan does

-- the old analyzer finds the table only when it is the one table in FROM
SET enable_analyzer = 1;

DROP TABLE IF EXISTS t_empty;
DROP TABLE IF EXISTS t_other;
CREATE TABLE t_empty (a UInt64, arr Array(UInt64)) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_other (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE HYPOTHETICAL INDEX i_a ON t_empty (a) TYPE minmax;

SELECT 'one table';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_empty WHERE a = 1) WHERE explain LIKE '  reason:%';

SELECT 'ARRAY JOIN';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a, x FROM t_empty ARRAY JOIN arr AS x WHERE a = 1) WHERE explain LIKE '  reason:%';

SELECT 'a random order';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_empty WHERE a = 1 SETTINGS inject_random_order_for_select_without_order_by = 1) WHERE explain LIKE '  reason:%';

SELECT 'a subquery';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM (SELECT a FROM t_empty) WHERE a = 1) WHERE explain LIKE '  reason:%';

SELECT 'a join with a table function';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_empty, numbers(10) AS n WHERE a = 1) WHERE explain LIKE '  reason:%';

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

DROP TABLE t_empty;
DROP TABLE t_other;
