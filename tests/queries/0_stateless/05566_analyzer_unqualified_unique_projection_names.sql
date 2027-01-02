-- A column reference in the SELECT list is named by its bare column name unless a result column of another table, or an expression,
-- has a name with the same first part as the qualified or the bare name, or a result column that keeps its name has the same first part
-- as the bare name, or the bare name would duplicate another result name.
-- https://github.com/ClickHouse/ClickHouse/issues/129643

SELECT '-- case 1: the issue, two and three tables';
SELECT * FROM (SELECT a.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id) FORMAT TSVWithNames;
SELECT * FROM (SELECT a.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id) FORMAT TSVWithNames;
SELECT a.id FROM values('id Int32', 1) a, values('id Int32', 1) b, values('id Int32', 1) c FORMAT TSVWithNames;

SELECT '-- case 2: outer references';
SELECT s.id FROM (SELECT a.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id) s;
WITH cte AS (SELECT a.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id) SELECT cte.id FROM cte;
SELECT id FROM (SELECT a.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id);

SELECT '-- case 3: right-side tables';
SELECT b.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id FORMAT TSVWithNames;
SELECT c.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id LEFT JOIN values('id Int32', 1) c ON a.id = c.id FORMAT TSVWithNames;

SELECT '-- case 4: names that collide keep their qualifiers';
SELECT a.id, b.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id FORMAT TSVWithNames;
SELECT a.id, b.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id FORMAT TSVWithNames;
SELECT a.id, 1 AS id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id FORMAT TSVWithNames;
SELECT a.id, a.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id FORMAT TSVWithNames;

SELECT '-- case 5: matchers';
SELECT a.* FROM values('id Int32, x Int32', (1, 10)) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id FORMAT TSVWithNames;
SELECT * FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id FORMAT TSVWithNames;
SELECT COLUMNS(a.id, a.x) FROM values('id Int32, x Int32', (1, 10)) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id FORMAT TSVWithNames;
SELECT a.COLUMNS('^(id|x)$') FROM values('id Int32, x Int32', (1, 10)) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id FORMAT TSVWithNames;

SELECT '-- case 6: explicit alias';
SELECT a.id AS `a.id` FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id FORMAT TSVWithNames;

SELECT '-- case 7: expressions are not column references';
SELECT a.id + 1 FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id FORMAT TSVWithNames;

SELECT '-- case 8: join_use_nulls and group_by_use_nulls';
SELECT c.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id LEFT JOIN values('id Int32', 2) c ON a.id = c.id FORMAT TSVWithNames SETTINGS join_use_nulls = 1;
SELECT a.id, count() AS cnt FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id GROUP BY a.id WITH ROLLUP ORDER BY a.id NULLS LAST FORMAT TSVWithNames SETTINGS group_by_use_nulls = 1;
SELECT s.id FROM (SELECT a.* APPLY (x -> x) FROM values('id Int32', 1, 3) a JOIN values('id Int32', 1, 3) b ON a.id = b.id JOIN values('id Int32', 1, 3) c ON a.id = c.id GROUP BY a.id WITH ROLLUP SETTINGS group_by_use_nulls = 1) AS s ORDER BY s.id NULLS LAST;
SELECT s.id FROM (SELECT COLUMNS(a.id) APPLY (x -> x) FROM values('id Int32', 1, 3) a JOIN values('id Int32', 1, 3) b ON a.id = b.id JOIN values('id Int32', 1, 3) c ON a.id = c.id GROUP BY a.id WITH ROLLUP SETTINGS group_by_use_nulls = 1) AS s ORDER BY s.id NULLS LAST;

SELECT '-- case 9: the compatibility setting restores the qualified names';
SELECT a.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id FORMAT TSVWithNames SETTINGS analyzer_compatibility_qualify_ambiguous_column_names = 1;
SELECT b.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id FORMAT TSVWithNames SETTINGS analyzer_compatibility_qualify_ambiguous_column_names = 1;
SELECT a.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id FORMAT TSVWithNames SETTINGS compatibility = '26.12';

SELECT '-- case 10: analyzer_compatibility_multiple_joins_qualify_column_names';
SELECT a.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id FORMAT TSVWithNames SETTINGS analyzer_compatibility_multiple_joins_qualify_column_names = 1;

SELECT '-- case 11: DESCRIBE, materialized views';
DESCRIBE (SELECT a.id, a.x FROM values('id Int32, x Int32', (1, 10)) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id);
CREATE TABLE t_a (id Int32, x Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_b (id Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_c (id Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_dst (id Int32, x Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_dst2 (id Int32, x Int32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_b VALUES (1);
INSERT INTO t_c VALUES (1);
CREATE MATERIALIZED VIEW mv TO t_dst AS SELECT a.id, a.x FROM t_a AS a JOIN t_b AS b ON a.id = b.id JOIN t_c AS c ON a.id = c.id;
INSERT INTO t_a VALUES (1, 10);
SELECT * FROM t_dst;
CREATE MATERIALIZED VIEW rmv REFRESH AFTER 1 YEAR SETTINGS all_replicas = 1 APPEND TO t_dst2 EMPTY AS SELECT a.id, a.x FROM t_a AS a JOIN t_b AS b ON a.id = b.id JOIN t_c AS c ON a.id = c.id;
SYSTEM REFRESH VIEW rmv;
SYSTEM WAIT VIEW rmv;
SELECT * FROM t_dst2;

SELECT '-- case 12: remote';
SELECT id FROM remote('127.0.0.{1,2}', view(SELECT a.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id)) ORDER BY id;

SELECT '-- case 13: matcher transformers';
SELECT r.* APPLY (x -> x, 'f_') FROM (SELECT 1 AS a) AS l CROSS JOIN (SELECT 2 AS a) AS r CROSS JOIN (SELECT 3 AS a) AS t FORMAT TSVWithNames;
SELECT l.* EXCEPT (b) FROM (SELECT 1 AS a, 2 AS b) AS l CROSS JOIN (SELECT 3 AS a) AS r CROSS JOIN (SELECT 4 AS a) AS t FORMAT TSVWithNames;
SELECT l.* REPLACE (x + 1 AS x) FROM (SELECT 1 AS a, 2 AS x) AS l CROSS JOIN (SELECT 3 AS a) AS r CROSS JOIN (SELECT 4 AS a) AS t FORMAT TSVWithNames;
SELECT a.* APPLY (x -> x) FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id FORMAT TSVWithNames;
SELECT t.* APPLY (x -> x, 't.') FROM values('id Int32', 1) AS t FORMAT TSVWithNames;
SELECT t.* APPLY (x -> (x AS `t.id`)) FROM values('id Int32', 1) AS t FORMAT TSVWithNames;
SELECT * EXCEPT (id) REPLACE (id AS `t.id`) FROM values('id Int32, `t.id` Int32', (1, 2)) AS t FORMAT TSVWithNames;
SELECT s.`t.id` FROM (SELECT * EXCEPT (id) REPLACE (id AS `t.id`) FROM values('id Int32, `t.id` Int32', (1, 2)) AS t) AS s;

SELECT '-- case 14: subcolumn';
CREATE TABLE t_s (id Int32, tup Tuple(x Int32)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_s2 (id Int32, tup Tuple(x Int32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_s VALUES (1, tuple(5));
INSERT INTO t_s2 VALUES (1, tuple(6));
SELECT a.tup.x FROM t_s AS a JOIN t_s2 AS b ON a.id = b.id JOIN t_c AS c ON a.id = c.id FORMAT TSVWithNames;
SELECT a.tup.x FROM (SELECT 1 AS id, CAST(tuple(5), 'Tuple(x Int32)') AS tup) AS a JOIN (SELECT 1 AS id, CAST(tuple(6), 'Tuple(x Int32)') AS tup) AS b USING (id) JOIN (SELECT 1 AS id) AS c USING (id) FORMAT TSVWithNames;
SELECT s.`tup.x` FROM (SELECT a.tup.x FROM (SELECT 1 AS id, CAST(tuple(5), 'Tuple(x Int32)') AS tup) AS a JOIN (SELECT 1 AS id, CAST(tuple(6), 'Tuple(x Int32)') AS tup) AS b USING (id) JOIN (SELECT 1 AS id) AS c USING (id)) AS s;
WITH s AS (SELECT a.tup.x FROM (SELECT 1 AS id, CAST(tuple(5), 'Tuple(x Int32)') AS tup) AS a JOIN (SELECT 1 AS id, CAST(tuple(6), 'Tuple(x Int32)') AS tup) AS b USING (id) JOIN (SELECT 1 AS id) AS c USING (id)) SELECT s.`tup.x` FROM s;
CREATE TABLE t_n (id Int32, n Nested(x Int32, y Int32)) ENGINE = Memory;
INSERT INTO t_n VALUES (1, [5], [6]);
SELECT a.n FROM t_n AS a JOIN t_n AS b ON a.id = b.id JOIN t_n AS c ON a.id = c.id FORMAT TSVWithNames;
SELECT s.n FROM (SELECT a.n FROM t_n AS a JOIN t_n AS b ON a.id = b.id JOIN t_n AS c ON a.id = c.id) AS s;
SELECT a.n, b.n FROM t_n AS a JOIN t_n AS b ON a.id = b.id JOIN t_n AS c ON a.id = c.id FORMAT TSVWithNames;

SELECT '-- case 15: later readers of the result column names';
SELECT a.all FROM (SELECT 1 AS id, 2 AS all) AS a JOIN (SELECT 1 AS id, 3 AS all) AS b ON a.id = b.id ORDER BY ALL; -- { serverError UNEXPECTED_EXPRESSION }
SELECT a.all FROM (SELECT 1 AS id, 2 AS all) AS a JOIN (SELECT 1 AS id, 3 AS all) AS b ON a.id = b.id JOIN (SELECT 1 AS id, 4 AS all) AS c ON a.id = c.id ORDER BY ALL; -- { serverError UNEXPECTED_EXPRESSION }
SELECT a.id AS all, a.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id ORDER BY ALL; -- { serverError UNEXPECTED_EXPRESSION }
SELECT a.id AS all, a.id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id FORMAT TSVWithNames;
-- INTERPOLATE refers to the result columns by name, so its SELECT keeps the qualified names.
SELECT a.id, b.v, b.v AS w FROM values('id Int32, v Int32', (1, 10), (3, 30)) a JOIN values('id Int32, v Int32', (1, 100), (3, 300)) b ON a.id = b.id
ORDER BY a.id WITH FILL TO 5 INTERPOLATE (w AS w + 10) FORMAT TSVWithNames;
SELECT a.id, b.v, b.v AS w FROM values('id Int32, v Int32', (1, 10), (3, 30)) a JOIN values('id Int32, v Int32', (1, 100), (3, 300)) b ON a.id = b.id JOIN values('id Int32, v Int32', (1, 1000), (3, 3000)) c ON a.id = c.id
ORDER BY a.id WITH FILL TO 5 INTERPOLATE (w AS w + 10) FORMAT TSVWithNames;

SELECT '-- case 16: an unqualified outer reference can match the renamed column';
SELECT v FROM (SELECT a.k, a.v FROM values('id Int32, k Int32, v String', (1, 7, 'a')) a JOIN values('id Int32, v String', (1, 'b')) b ON a.id = b.id JOIN values('id Int32, v String', (1, 'c')) c ON a.id = c.id) AS s JOIN values('k Int32, v String', (7, 'd')) d ON s.k = d.k;
SELECT v FROM (SELECT a.k, a.v FROM values('id Int32, k Int32, v String', (1, 7, 'a')) a JOIN values('id Int32, v String', (1, 'b')) b ON a.id = b.id JOIN values('id Int32, v String', (1, 'c')) c ON a.id = c.id) AS s JOIN values('k Int32, v String', (7, 'd')) d ON s.k = d.k SETTINGS analyzer_compatibility_qualify_ambiguous_column_names = 1;
SELECT v FROM (SELECT a.k, a.v FROM values('id Int32, k Int32, v String', (1, 7, 'a')) a JOIN values('id Int32, v String', (1, 'b')) b ON a.id = b.id JOIN values('id Int32, v String', (1, 'c')) c ON a.id = c.id) AS s JOIN values('k Int32, v String', (7, 'd')) d ON s.k = d.k JOIN values('k Int32', 7) e ON s.k = e.k; -- { serverError AMBIGUOUS_IDENTIFIER }

SELECT '-- case 17: a COLUMNS item with the table name of an aliased table';
SELECT COLUMNS(t_a.id) FROM t_a AS a JOIN t_b AS b ON a.id = b.id JOIN t_c AS c ON a.id = c.id FORMAT TSVWithNames;
SELECT s.id FROM (SELECT COLUMNS(t_a.id) FROM t_a AS a JOIN t_b AS b ON a.id = b.id JOIN t_c AS c ON a.id = c.id) AS s;

SELECT '-- case 18: a name sharing its first part with a column of another table or an expression keeps its qualifier';
SELECT b.tup.x, a.tup FROM (SELECT CAST(tuple(5), 'Tuple(x Int32)') AS tup) AS a CROSS JOIN (SELECT CAST(tuple(6), 'Tuple(x Int32)') AS tup) AS b FORMAT TSVWithNames;
SELECT s.tup.x FROM (SELECT b.tup.x, a.tup FROM (SELECT CAST(tuple(5), 'Tuple(x Int32)') AS tup) AS a CROSS JOIN (SELECT CAST(tuple(6), 'Tuple(x Int32)') AS tup) AS b) AS s;
SELECT a.tup.*, b.tup.x FROM (SELECT CAST(tuple(5), 'Tuple(x Int32)') AS tup) AS a CROSS JOIN (SELECT CAST(tuple(6), 'Tuple(x Int32)') AS tup) AS b FORMAT TSVWithNames;
SELECT `tup.x` FROM (SELECT a.tup.*, b.tup.x FROM (SELECT CAST(tuple(5), 'Tuple(x Int32)') AS tup) AS a CROSS JOIN (SELECT CAST(tuple(6), 'Tuple(x Int32)') AS tup) AS b) AS s CROSS JOIN (SELECT 7 AS `tup.x`) AS d;
CREATE TABLE t_n2 (id Int32, n Nested(x Int32, y Int32)) ENGINE = Memory;
INSERT INTO t_n2 VALUES (1, [7], [8]);
SELECT a.n.x, a.n.y, b.n FROM t_n AS a JOIN t_n2 AS b ON a.id = b.id FORMAT TSVWithNames;
SELECT s.n FROM (SELECT a.n.x, a.n.y, b.n FROM t_n AS a JOIN t_n2 AS b ON a.id = b.id) AS s;
SELECT a.tup.x, b.tup.y FROM (SELECT CAST((5, 6), 'Tuple(x Int32, y Int32)') AS tup) AS a CROSS JOIN (SELECT CAST((7, 8), 'Tuple(x Int32, y Int32)') AS tup) AS b CROSS JOIN (SELECT 1 AS tup) AS c FORMAT TSVWithNames;
SELECT b.`n.x`, [2] AS `n.y` FROM (SELECT [1] AS `n.x`) AS a CROSS JOIN (SELECT [7] AS `n.x`) AS b FORMAT TSVWithNames;
SELECT s.n FROM (SELECT b.`n.x`, [2] AS `n.y` FROM (SELECT [1] AS `n.x`) AS a CROSS JOIN (SELECT [7] AS `n.x`) AS b) AS s;
SELECT b.`n.y`, nested(['x', 'y'], b.`n.x`, [99]) AS n FROM (SELECT [0] AS `n.y`) AS a CROSS JOIN (SELECT [1] AS `n.x`, [2] AS `n.y`) AS b FORMAT TSVWithNames;
SELECT s.n.y FROM (SELECT b.`n.y`, nested(['x', 'y'], b.`n.x`, [99]) AS n FROM (SELECT [0] AS `n.y`) AS a CROSS JOIN (SELECT [1] AS `n.x`, [2] AS `n.y`) AS b) AS s;
SELECT s.n.y FROM (SELECT b.`n.y`, nested(['x', 'y'], b.`n.x`, a.`n.y`) AS n FROM (SELECT [5] AS `n.y`) AS a CROSS JOIN (SELECT [1] AS `n.x`, [2] AS `n.y`) AS b) AS s;
SELECT s.n.y FROM (SELECT b.`n.y`, nested(['x', 'y'], b.`n.x`, b.`m.y`) AS n FROM (SELECT [5] AS `n.y`) AS a CROSS JOIN (SELECT [1] AS `n.x`, [2] AS `n.y`, [3] AS `m.y`) AS b) AS s;
SELECT s.n.x FROM (SELECT b.`n.x`, nested(['y', 'x'], b.`n.y`, b.`n.y`) AS n FROM (SELECT [0] AS `n.x`) AS a CROSS JOIN (SELECT [1] AS `n.x`, [10] AS `n.y`) AS b) AS s;
DESCRIBE (SELECT 7 AS `b.id`, b.id FROM (SELECT 5 AS id) AS a CROSS JOIN (SELECT 6 AS id) AS b);
SELECT s.`b.id` FROM (SELECT 7 AS `b.id`, b.id FROM (SELECT 5 AS id) AS a CROSS JOIN (SELECT 6 AS id) AS b) AS s;
SELECT a.id.x, a.x AS `id.x` FROM (SELECT CAST(tuple(1), 'Tuple(x Int32)') AS id, 10 AS x) AS a CROSS JOIN (SELECT 2 AS id) AS b CROSS JOIN (SELECT 3 AS id) AS c FORMAT TSVWithNames;
SELECT s.`id.x` FROM (SELECT a.id.x, a.x AS `id.x` FROM (SELECT CAST(tuple(1), 'Tuple(x Int32)') AS id, 10 AS x) AS a CROSS JOIN (SELECT 2 AS id) AS b CROSS JOIN (SELECT 3 AS id) AS c) AS s;
SELECT s.`id.x` FROM (WITH a.x AS `id.x` SELECT a.id.x, `id.x` FROM (SELECT CAST(tuple(1), 'Tuple(x Int32)') AS id, 10 AS x) AS a CROSS JOIN (SELECT 2 AS id) AS b CROSS JOIN (SELECT 3 AS id) AS c) AS s;

SELECT '-- case 19: a bare name is not used if a result column that keeps its name has the same first part';
SELECT b.`tup.x`, getSubcolumn(b.tup, 'x') AS `tup.x` FROM (SELECT 0 AS `tup.x`) AS a CROSS JOIN (SELECT CAST(tuple(5), 'Tuple(x UInt8)') AS tup, 6 AS `tup.x`) AS b FORMAT TSVWithNames;
SELECT s.`tup.x` FROM (SELECT b.`tup.x`, getSubcolumn(b.tup, 'x') AS `tup.x` FROM (SELECT 0 AS `tup.x`) AS a CROSS JOIN (SELECT CAST(tuple(5), 'Tuple(x UInt8)') AS tup, 6 AS `tup.x`) AS b) AS s;
SELECT s.`tup.x` FROM (WITH getSubcolumn(b.tup, 'x') AS `tup.x` SELECT b.`tup.x`, `tup.x` FROM (SELECT 0 AS `tup.x`) AS a CROSS JOIN (SELECT CAST(tuple(5), 'Tuple(x UInt8)') AS tup, 6 AS `tup.x`) AS b) AS s;
SELECT s.n FROM (SELECT b.n, nested(['x'], b.`n.x`) AS n FROM (SELECT 0 AS n) AS a CROSS JOIN (SELECT 6 AS n, [5] AS `n.x`) AS b) AS s;
SELECT s.n FROM (SELECT b.n, nested(['x'], b.`n.x`) AS n FROM (SELECT 0 AS n) AS a CROSS JOIN (SELECT [5] AS `n.x`, [6] AS `n.y`) AS b) AS s;
SELECT b.`tup.x.y`, getSubcolumn(b.tup, 'x') AS `tup.x` FROM (SELECT 0 AS `tup.x.y`) AS a CROSS JOIN (SELECT CAST(tuple(tuple(5)), 'Tuple(x Tuple(y UInt8))') AS tup, 6 AS `tup.x.y`) AS b FORMAT TSVWithNames;
SELECT s.tup.x.y FROM (SELECT b.`tup.x.y`, getSubcolumn(b.tup, 'x') AS `tup.x` FROM (SELECT 0 AS `tup.x.y`) AS a CROSS JOIN (SELECT CAST(tuple(tuple(5)), 'Tuple(x Tuple(y UInt8))') AS tup, 6 AS `tup.x.y`) AS b) AS s;
SELECT s.tup.x.y FROM (SELECT b.`tup.x.y`, b.tup AS tup FROM (SELECT 0 AS `tup.x.y`) AS a CROSS JOIN (SELECT CAST(tuple(tuple(5)), 'Tuple(x Tuple(y UInt8))') AS tup, 6 AS `tup.x.y`) AS b) AS s;
SELECT s.n.x.y FROM (SELECT b.`n.x.y`, nested(['x'], b.`n.x`) AS n FROM (SELECT [0] AS `n.x.y`) AS a CROSS JOIN (SELECT CAST([tuple(5)], 'Array(Tuple(y UInt8))') AS `n.x`, [6] AS `n.x.y`) AS b) AS s;
SELECT b.n, b.`n.x` AS `n.x` FROM (SELECT 0 AS n) AS a CROSS JOIN (SELECT 6 AS n, [5] AS `n.x`) AS b FORMAT TSVWithNames;
SELECT s.n FROM (SELECT b.n, b.`n.x` AS `n.x` FROM (SELECT 0 AS n) AS a CROSS JOIN (SELECT 6 AS n, [5] AS `n.x`) AS b) AS s;
SELECT s.n FROM (SELECT b.`n.x`, b.`n.y` FROM (SELECT [1] AS `n.x`) AS a CROSS JOIN (SELECT [7] AS `n.x`, [8] AS `n.y`) AS b) AS s;
-- `n.x` keeps its name because of `0 AS x`, so `t_n3.n` keeps its name, so `n.t_n3` keeps its name.
CREATE TABLE t_n3 (x Array(Int32), n Array(Int32), t_n3 Int32) ENGINE = Memory;
INSERT INTO t_n3 VALUES ([5], [6], 7);
SELECT n.t_n3, t_n3.n, n.x, 0 AS x FROM t_n3 AS n CROSS JOIN (SELECT [0] AS x, [0] AS n, 0 AS t_n3) AS a CROSS JOIN (SELECT 1 AS z) AS c FORMAT TSVWithNames;
SELECT s.n FROM (SELECT n.t_n3, t_n3.n, n.x, 0 AS x FROM t_n3 AS n CROSS JOIN (SELECT [0] AS x, [0] AS n, 0 AS t_n3) AS a CROSS JOIN (SELECT 1 AS z) AS c) AS s;
SELECT s.t_n3 FROM (SELECT n.t_n3, t_n3.n, n.x, 0 AS x FROM t_n3 AS n CROSS JOIN (SELECT [0] AS x, [0] AS n, 0 AS t_n3) AS a CROSS JOIN (SELECT 1 AS z) AS c) AS s;
CREATE TABLE t_as_alias ENGINE = Memory AS SELECT a.id, a.id AS id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id;
SELECT * FROM t_as_alias FORMAT TSVWithNames;
CREATE TABLE t_as_using ENGINE = Memory AS SELECT a.id, id FROM values('id Int32', 1) a JOIN values('id Int32', 1) b USING (id) JOIN values('id Int32', 1) c USING (id);
SELECT * FROM t_as_using FORMAT TSVWithNames;
CREATE TABLE t_as_qualifiers ENGINE = Memory AS SELECT a.id, t_b.id FROM t_b AS a JOIN values('id Int32', 1) b ON a.id = b.id JOIN values('id Int32', 1) c ON a.id = c.id;
SELECT * FROM t_as_qualifiers FORMAT TSVWithNames;

SELECT '-- case 20: with enable_case_insensitive_syntax the names are compared ignoring case';
CREATE TABLE t_u (Id Int32, Tup Tuple(X Int32), M Map(String, Int32), N Nested(X Int32, y Int32)) ENGINE = MergeTree ORDER BY Id;
INSERT INTO t_u VALUES (1, tuple(5), map('Abc', 7), [8], [9]);
CREATE TABLE t_ud (`Tup.X` Int32) ENGINE = Memory;
INSERT INTO t_ud VALUES (6);
SET enable_case_insensitive_syntax = 1;
SELECT a.*, b.* FROM t_a AS a JOIN t_u AS b ON a.id = b.id FORMAT TSVWithNames;
SELECT s.ID FROM (SELECT a.*, b.* FROM t_a AS a JOIN t_u AS b ON a.id = b.id) AS s;
SELECT s.ID FROM (SELECT 7 AS id, a.* FROM t_u AS a JOIN t_u AS b ON a.id = b.id JOIN t_u AS c ON a.id = c.id) AS s;
SELECT a.Id, a.Tup.X, a.M.key_Abc, a.N FROM t_u AS a JOIN t_u AS b ON a.id = b.id JOIN t_u AS c ON a.id = c.id FORMAT TSVWithNames;
SELECT s.Id, s.Tup.X, s.M.key_Abc, s.N FROM (SELECT a.Id, a.Tup.X, a.M.key_Abc, a.N FROM t_u AS a JOIN t_u AS b ON a.id = b.id JOIN t_u AS c ON a.id = c.id) AS s;
SELECT a.* FROM t_u AS a JOIN t_u AS b ON a.id = b.id JOIN t_u AS c ON a.id = c.id FORMAT TSVWithNames;
SELECT a.Id, b.ID FROM t_u AS a JOIN t_u AS b ON a.id = b.id JOIN t_u AS c ON a.id = c.id FORMAT TSVWithNames;
SELECT s.tup.x FROM (SELECT b.*, a.tup FROM (SELECT CAST(tuple(5), 'Tuple(x Int32)') AS tup, 0 AS `tup.x`) AS a CROSS JOIN t_ud AS b) AS s;
SET enable_case_insensitive_syntax = 0;

DROP TABLE t_ud;
DROP TABLE t_u;
DROP TABLE t_as_qualifiers;
DROP TABLE t_as_using;
DROP TABLE t_as_alias;
DROP TABLE t_n3;
DROP TABLE rmv;
DROP TABLE mv;
