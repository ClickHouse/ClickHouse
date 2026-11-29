-- A reference to a materialized CTE that is replaced by its subquery must not read subcolumns of the temporary table:
-- it was an exception `Not found column ... in block`.

SET enable_analyzer = 1;
SET enable_materialized_cte = 1;

SELECT '-- MATERIALIZED, referenced once: inlined';
WITH m AS MATERIALIZED (SELECT CAST((number, 2), 'Tuple(a UInt64, b UInt64)') AS x FROM numbers(2))
SELECT x.a, x.b FROM m ORDER BY x.a;

SELECT '-- MATERIALIZED, referenced twice';
WITH m AS MATERIALIZED (SELECT CAST((number, 2), 'Tuple(a UInt64, b UInt64)') AS x FROM numbers(2))
SELECT m.x.a, m2.x.b FROM m, m AS m2 ORDER BY ALL;

SELECT '-- materialized automatically, referenced once: inlined';
WITH m AS (SELECT CAST((number, count()), 'Tuple(a UInt64, b UInt64)') AS x FROM numbers(2) GROUP BY number)
SELECT x.a, x.b FROM m ORDER BY x.a;

SELECT '-- materialized automatically, referenced twice';
WITH m AS (SELECT CAST((number, count()), 'Tuple(a UInt64, b UInt64)') AS x FROM numbers(2) GROUP BY number)
SELECT m.x.a, m2.x.b FROM m, m AS m2 ORDER BY ALL;

SELECT '-- materialized automatically, referenced twice, a reference is filtered by a key: inlined';
WITH m AS (SELECT number AS k, CAST((number, count()), 'Tuple(a UInt64, b UInt64)') AS x FROM numbers(2) GROUP BY number)
SELECT m.k, m.x.a, m2.x.b FROM m, m AS m2 WHERE m.k = 1 ORDER BY ALL;

SELECT '-- subcolumns of Array and Nullable';
WITH m AS (SELECT number % 2 AS k, groupArray(number) AS arr, toNullable(count()) AS n FROM numbers(5) GROUP BY k)
SELECT arr.size0, n.null FROM m ORDER BY k;
WITH m AS (SELECT number % 2 AS k, groupArray(number) AS arr, toNullable(count()) AS n FROM numbers(5) GROUP BY k)
SELECT a.k, a.arr.size0, b.n.null FROM m AS a INNER JOIN m AS b USING (k) ORDER BY k;
