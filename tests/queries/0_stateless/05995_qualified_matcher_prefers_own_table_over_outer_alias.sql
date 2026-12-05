-- https://github.com/ClickHouse/ClickHouse/issues/136425
-- A qualified matcher in a subquery binds to a table of its own FROM before an alias of an enclosing query.

WITH j AS (SELECT s.*, c.b FROM (SELECT 1 a) s LEFT JOIN (SELECT 1 a, 2 b) c ON s.a = c.a),
g AS (SELECT a, sum(b) b FROM j GROUP BY a)
SELECT arraySort(x -> x.1, groupArray(tuple(a))) s FROM g SETTINGS join_use_nulls = 1;
WITH j AS (SELECT s.*, c.b FROM (SELECT 1 a) s LEFT JOIN (SELECT 1 a, 2 b) c ON s.a = c.a),
g AS (SELECT a, sum(b) b FROM j GROUP BY a)
SELECT arraySort(x -> x.1, groupArray(tuple(a))) s FROM g SETTINGS join_use_nulls = 0;

SELECT tuple(5) AS s, * FROM (SELECT s.* FROM (SELECT 7 AS a) AS s);
WITH tuple(5) AS s SELECT * FROM (SELECT s.* FROM (SELECT 7 AS a) AS s);
WITH j AS (SELECT s.* FROM (SELECT 7 AS a) AS s) SELECT tuple(5) AS s, * FROM j;
SELECT tuple(5) AS s, (SELECT s.* FROM (SELECT 7 AS a) AS s);
SELECT tuple(5) AS s, * FROM (SELECT s.* FROM numbers(1) AS s);
SELECT tuple(5) AS one, * FROM (SELECT one.* FROM system.one);
SELECT tuple(5) AS s, * FROM (SELECT s.COLUMNS('a') FROM (SELECT 7 AS a, 8 AS b) AS s);
SELECT tuple(5) AS s, * FROM (SELECT arrayMap(x -> s.*, [1]) FROM (SELECT 7 AS a) AS s);
SELECT tuple(x) AS s FROM (SELECT 1 AS x) AS t1, (SELECT s.* FROM (SELECT 7 AS a) AS s) AS t2;
-- A qualifier naming two tables of the subquery is ambiguous there, as in the subquery on its own.
SELECT tuple(5) AS one, * FROM (SELECT one.* FROM system.one CROSS JOIN system.one); -- { serverError AMBIGUOUS_IDENTIFIER }

-- Without a table `s` in the subquery the alias of the enclosing query is expanded.
SELECT tuple(5) AS s, * FROM (SELECT s.* FROM (SELECT 7 AS a) AS t);
SELECT tuple(5) AS today, * FROM (SELECT today.* FROM (SELECT 7 AS a) AS t);
SELECT CAST(tuple(tuple(tuple(5))), 'Tuple(b Tuple(c Tuple(x UInt8)))') AS a, * FROM (SELECT a.b.c.* FROM (SELECT 7 AS q) AS t) SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 0;
-- In its own query an alias takes precedence over a table with the same name.
SELECT tuple(5) AS s, s.* FROM (SELECT 7 AS a) AS s SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 0;
SELECT tuple(5) AS one, one.* FROM system.one CROSS JOIN system.one SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 0;
SELECT tuple(5) AS x, * FROM (SELECT x AS s, s.* FROM (SELECT 7 AS a) AS s) SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 0;
-- A table of an enclosing query, here the self-reference of a recursive CTE, does not hide an alias of an enclosing query.
WITH RECURSIVE r AS (SELECT 1 AS a UNION ALL SELECT a + 1 FROM r WHERE a < 3 AND (SELECT count() FROM (SELECT r.* FROM (SELECT 1 AS q) AS t)) > 0)
SELECT tuple(5) AS r, * FROM r ORDER BY a SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 0;
