-- Random settings limits: send_table_structure_on_insert_with_inline_data=(1, 1)
-- The Trino semantics that are not expressible in the translated SQL alone:
-- the settings that back them must survive an explicit `SETTINGS` clause and a
-- wrapping statement, joined `UNNEST` must pad with NULLs, and the aggregates
-- must return NULL (not the type default) over an empty input.

SET enable_trino_dialect = 1;
SET dialect = 'trino';

SELECT '-- the semantic settings survive an explicit SETTINGS clause';
SELECT l.x, r.y
FROM (VALUES 1, 2) AS l(x)
LEFT JOIN (VALUES (1, 10)) AS r(x, y) ON l.x = r.x
ORDER BY l.x
SETTINGS max_threads = 1;

SELECT '-- ... and a set operation keeps the numeric supertype, not Variant';
SELECT toTypeName(x) FROM (SELECT CAST(1 AS INTEGER) AS x UNION ALL SELECT 2.5E0 AS x) AS t LIMIT 1 SETTINGS max_threads = 1;

SELECT '-- ... and hold for a wrapping INSERT ... SELECT';
CREATE TEMPORARY TABLE t_trino_wrap (y Nullable(BIGINT));
INSERT INTO t_trino_wrap SELECT r.y FROM (VALUES 1) AS l(x) LEFT JOIN (VALUES (2, 10)) AS r(x, y) ON l.x = r.x;
SELECT * FROM t_trino_wrap;

SELECT '-- integer division truncates toward zero, as in Trino';
SELECT 5 / 2, -7 / 2, 7 / -2, CAST(-7 AS BIGINT) / CAST(2 AS BIGINT);
SELECT x / 10 * 10 FROM (VALUES 17, 25, -17) AS t(x) ORDER BY x;

SELECT '-- ... a non-integer operand keeps the fractional quotient';
SELECT 7 / 2.0, CAST(7 AS DOUBLE) / 2, 7 / 2e0, log(2, 8);

SELECT '-- ... to_unixtime returns DOUBLE, so its quotient keeps the fraction';
SELECT to_unixtime(from_unixtime(90, 'UTC')) / 60;
SELECT (to_unixtime(TIMESTAMP '2024-01-01 00:01:30') - to_unixtime(TIMESTAMP '2024-01-01 00:00:00')) / 60;

SELECT '-- ... sign returns the type of its argument, so the quotient of a DOUBLE sign keeps the fraction';
SELECT sign(-2.5e0) / 2, sign(REAL '-3') / 2, sign(-7) / 2, sign(CAST(7 AS BIGINT)) / 2;
SELECT toTypeName(sign(2e0)), toTypeName(sign(REAL '2')), toTypeName(sign(TINYINT '2')), toTypeName(sign(SMALLINT '2')), toTypeName(sign(CAST(2 AS INTEGER))), toTypeName(sign(BIGINT '2')), toTypeName(sign(strpos('abc', 'c')));
SELECT sign(nan()), sign(CAST('-0' AS DOUBLE)), sign(DOUBLE '-Infinity'), sign(CAST(NULL AS DOUBLE)), sign(strpos('abc', 'c')), sign(DECIMAL '-0.5');
SELECT i, sign(x) / 2, toTypeName(sign(x)) FROM (VALUES (1, -2.5e0), (2, 2.5e0), (3, 0e0), (4, nan())) AS t(i, x) ORDER BY i;
SELECT sign(TIMESTAMP '2024-01-01 00:00:00'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT sign(sign(sign(sign(sign(sign(sign(sign(sign(sign(-2.5e0)))))))))) / 2;

SELECT '-- ... a NULL operand gives NULL, a zero divisor fails';
SELECT CAST(NULL AS INTEGER) / 2;
SELECT x / y FROM (VALUES (1, 0)) AS t(x, y); -- { serverError ILLEGAL_DIVISION }

SELECT '-- ... a view keeps the integer division of its definition';
CREATE VIEW v_trino_division AS SELECT 5 / 2 AS q;
SELECT q FROM v_trino_division;
DROP VIEW v_trino_division;

SELECT '-- ... and in the VALUES of an INSERT that the client sends synchronously';
SET async_insert = 0;
CREATE TEMPORARY TABLE t_trino_values (q DOUBLE);
INSERT INTO t_trino_values VALUES (5 / 2);
SELECT q FROM t_trino_values;

SELECT '-- ... and an explicit SETTINGS clause still wins';
SELECT 5 / 2 SETTINGS sql_compatible_division_for_integers = 0;

SELECT '-- LEFT JOIN UNNEST over an empty array yields NULL, not the default';
SELECT s.id, u.x
FROM (VALUES (1, ARRAY[10, 20]), (2, CAST(ARRAY[] AS ARRAY(INTEGER)))) AS s(id, a)
LEFT JOIN UNNEST(s.a) AS u(x) ON TRUE
ORDER BY s.id, u.x;

SELECT '-- CROSS JOIN UNNEST of arrays of different lengths pads with NULLs';
SELECT t.x, t.y
FROM (VALUES 1) AS s(d)
CROSS JOIN UNNEST(ARRAY[1, 2, 3], ARRAY['x', 'y']) AS t(x, y)
ORDER BY t.x;

SELECT '-- the column aliases of a joined UNNEST are reachable through its table alias';
SELECT t.x, t.n
FROM (VALUES 1) AS s(d)
CROSS JOIN UNNEST(ARRAY['a', 'b']) WITH ORDINALITY AS t(x, n)
ORDER BY t.n;

SELECT '-- array_agg keeps NULL elements';
SELECT array_agg(x) FROM (VALUES 1, NULL, 2) AS t(x);
SELECT array_agg(DISTINCT x) FROM (VALUES 1, NULL, 1) AS t(x);

SELECT '-- the aggregates return NULL over an empty input, also with DISTINCT';
SELECT sum(DISTINCT x), avg(DISTINCT x), min(DISTINCT x), max(DISTINCT x)
FROM (VALUES 1, 2) AS t(x)
WHERE x > 100;

SELECT '-- ... and over an empty window frame';
SELECT sum(x) OVER (ORDER BY x ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS s
FROM (VALUES 1, 2) AS t(x)
ORDER BY x;

SELECT '-- ... and for an EXPLAIN wrapper';
SELECT count() > 0 FROM (
    EXPLAIN QUERY TREE
    SELECT r.y FROM (VALUES 1) AS l(x) LEFT JOIN (VALUES (2, 10)) AS r(x, y) ON l.x = r.x
) WHERE explain LIKE '%Nullable%';

SELECT '-- LEFT JOIN UNNEST of an element type that cannot be Nullable is rejected';
SELECT u.x
FROM (VALUES 1) AS s(d)
LEFT JOIN UNNEST(ARRAY[ARRAY[1, 2]]) AS u(x) ON TRUE; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT '-- the subtotal rows of ROLLUP, CUBE and GROUPING SETS have NULL keys, not the defaults';
SELECT x, count(*) FROM (VALUES 1, 1, 2) AS t(x) GROUP BY ROLLUP (x) ORDER BY x NULLS LAST;
SELECT s, count(*) FROM (VALUES 'a', 'b') AS t(s) GROUP BY GROUPING SETS ((s), ()) ORDER BY s NULLS LAST;
SELECT x, y, count(*) FROM (VALUES (1, 'a')) AS t(x, y) GROUP BY CUBE (x, y) ORDER BY x NULLS LAST, y NULLS LAST;

SELECT '-- ... a plain GROUP BY keeps the key type';
SELECT toTypeName(x) FROM (VALUES 1) AS t(x) GROUP BY x;

SELECT '-- ... and an explicit SETTINGS clause still wins';
SELECT x, count(*) FROM (VALUES 1, 1, 2) AS t(x) GROUP BY ROLLUP (x) ORDER BY x SETTINGS group_by_use_nulls = 0;
