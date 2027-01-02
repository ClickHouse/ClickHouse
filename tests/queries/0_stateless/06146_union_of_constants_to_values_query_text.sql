-- A chain of `UNION ALL` / `UNION DISTINCT` of queries that select only literals, which is replaced by a single query
-- from the `values` table function (see `06140_union_of_constants_to_values`), is written as the chain again
-- where a query tree is written as a query: for `view(...)`, for another server, in `EXPLAIN SYNTAX`.

SET optimize_min_union_of_constants_chain_length = 3;

SELECT '-- In a query the chain is written as the chain, so it is the same chain wherever a query tree is built from the query again';
SELECT countIf(explain LIKE '%TABLE_FUNCTION%is_union_of_constants: 1%') FROM (EXPLAIN QUERY TREE SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3);
SELECT count() FROM view(SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) SETTINGS max_rows_to_read = 2;
SELECT sum(length(x)) FROM view(SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' AS x UNION ALL SELECT 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' UNION ALL SELECT 'cccccccccccccccccccccccccccccccc') SETTINGS max_bytes_to_read = 10;
SELECT count() FROM remote('127.0.0.{2,3}', system.one) WHERE toString(dummy) IN (SELECT '0' UNION ALL SELECT 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' UNION ALL SELECT 'cccccccccccccccccccccccccccccccc') SETTINGS max_bytes_to_read = 10;
SELECT count() FROM remote('127.0.0.{2,3}', system.one) WHERE toString(dummy) IN (SELECT '0' UNION ALL SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' UNION ALL SELECT '1');
SELECT count() FROM view(SELECT 1 AS x UNION DISTINCT SELECT 2 UNION DISTINCT SELECT 1);
SELECT x, y FROM view(SELECT 0 AS x, 1 AS y UNION ALL SELECT 0, 2 UNION ALL SELECT 0, 3) ORDER BY y;
SELECT a, b FROM view(SELECT * FROM (SELECT 1, 'a' UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, 'c') AS t (a, b)) ORDER BY a;
SELECT b FROM remote('127.0.0.{2,3}', view(WITH t (a, b) AS (SELECT 1, 'a' UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, 'c') SELECT * FROM t)) ORDER BY b;
SELECT count() FROM view(SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3 SETTINGS max_threads = 1);

SELECT '-- A query plan that is sent to another server instead of the text of the query has the plan of the chain: its rows are not data that the query reads there either';
SELECT count() FROM remote('127.0.0.{2,3}', system.one) WHERE toString(dummy) IN (SELECT '0' UNION ALL SELECT 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' UNION ALL SELECT 'cccccccccccccccccccccccccccccccc') SETTINGS max_bytes_to_read = 10, serialize_query_plan = 1;
SELECT dummy, y FROM remote('127.0.0.{2,3}', system.one) AS o JOIN (SELECT 0 AS x, 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' AS y, 5 AS z UNION ALL SELECT 0, 'b', 5 UNION ALL SELECT 2, 'c', 5) AS u ON o.dummy = u.x ORDER BY ALL SETTINGS max_bytes_to_read = 10, serialize_query_plan = 1;

SELECT '-- The chain is planned with the settings of its query and of the queries around it, which the other server does not have';
SELECT count() FROM remote('127.0.0.{2,3}', numbers(3)) WHERE number IN (SELECT 0 UNION ALL SELECT 1 UNION ALL SELECT 2 SETTINGS additional_table_filters = {}) SETTINGS additional_table_filters = {'system.one': 'dummy != 0'}, serialize_query_plan = 1;
SELECT count() FROM remote('127.0.0.{2,3}', numbers(3)) WHERE number IN (SELECT x FROM (SELECT 0 AS x UNION ALL SELECT 1 UNION ALL SELECT 2) SETTINGS additional_table_filters = {}) SETTINGS additional_table_filters = {'system.one': 'dummy != 0'}, serialize_query_plan = 1;
SELECT number, y FROM remote('127.0.0.{2,3}', numbers(3)) AS n JOIN (SELECT x, y FROM (SELECT 0 AS x, 'a' AS y, 7 AS z UNION ALL SELECT 1, 'b', 7 UNION ALL SELECT 2, 'c', 7) SETTINGS additional_table_filters = {}) AS u ON n.number = u.x ORDER BY ALL SETTINGS additional_table_filters = {'system.one': 'dummy != 0'}, serialize_query_plan = 1;

SELECT '-- It is written as a UNION, so it is a UNION there as well: IN is not replaced by GLOBAL IN in a view';
SELECT count() FROM view(SELECT dummy FROM remote('127.0.0.{2,3}', system.one) WHERE dummy IN (SELECT 0 AS x UNION ALL SELECT 1 UNION ALL SELECT 2)) SETTINGS prefer_global_in_and_join = 1, max_rows_to_transfer = 1;
SELECT count() FROM remote('127.0.0.{2,3}', view(SELECT dummy FROM remote('127.0.0.{4,5}', system.one) WHERE dummy IN (SELECT 0 AS x UNION ALL SELECT 1 UNION ALL SELECT 2))) SETTINGS prefer_global_in_and_join = 1, max_rows_to_transfer = 1;

SELECT '-- It is written with the columns that are left in the query, under the names that the query around it uses';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT x FROM (SELECT 1 AS x, 'a' AS y UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, 'c');
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT b FROM (SELECT 1, 'a' UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, 'c') AS t (a, b);
SELECT sum(x) FROM view(SELECT x FROM (SELECT 1 AS x, 'a' AS y UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, 'c'));
SELECT x FROM view(SELECT x FROM (SELECT 1 AS x, 1 AS y UNION DISTINCT SELECT 1, 2 UNION DISTINCT SELECT 1, 2)) ORDER BY x;

SELECT '-- A column of the same constants is written with its literals, so the chain is of literals again and is replaced where the query is read';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS k, NULL AS n, [1, NULL] AS a, (1, 'q') AS t, true AS b UNION ALL SELECT 2, NULL, [1, NULL], (1, 'q'), true UNION ALL SELECT 3, NULL, [1, NULL], (1, 'q'), true;
SELECT count() FROM (EXPLAIN PLAN SELECT * FROM view(SELECT 1 AS k, NULL AS n, [1, NULL] AS a, (1, 'q') AS t, true AS b UNION ALL SELECT 2, NULL, [1, NULL], (1, 'q'), true UNION ALL SELECT 3, NULL, [1, NULL], (1, 'q'), true)) WHERE explain LIKE '%Values%';
SELECT *, toTypeName(n), toTypeName(a), toTypeName(t), toTypeName(b) FROM remote('127.0.0.2', view(SELECT 1 AS k, NULL AS n, [1, NULL] AS a, (1, 'q') AS t, true AS b UNION ALL SELECT 2, NULL, [1, NULL], (1, 'q'), true UNION ALL SELECT 3, NULL, [1, NULL], (1, 'q'), true)) ORDER BY k;

SELECT '-- A long constant is sent to another server as a scalar: every query of the chain that is written has it';
SELECT dummy, length(s), k FROM remote('127.0.0.{2,3}', system.one) AS o
INNER JOIN (SELECT 0 AS d, 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx' AS s, 1 AS k UNION ALL SELECT 0, 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx', 2 UNION ALL SELECT 1, 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx', 3) AS j ON o.dummy = j.d
ORDER BY ALL;

SELECT '-- The argument of view is written before it is resolved, where a constant with no alias names its column by what it is written as: the names are the same';
SELECT * FROM view(SELECT NULL, [1], (1, 'a'), 1, 'b', NULL AS n, 2 AS x UNION ALL SELECT NULL, [2], (2, 'b'), 2, 'c', NULL, 3 UNION ALL SELECT NULL, [3], (3, 'c'), 3, 'd', NULL, 4) ORDER BY x LIMIT 1 FORMAT TSVWithNamesAndTypes SETTINGS optimize_min_union_of_constants_chain_length = 0;
SELECT * FROM view(SELECT NULL, [1], (1, 'a'), 1, 'b', NULL AS n, 2 AS x UNION ALL SELECT NULL, [2], (2, 'b'), 2, 'c', NULL, 3 UNION ALL SELECT NULL, [3], (3, 'c'), 3, 'd', NULL, 4) ORDER BY x LIMIT 1 FORMAT TSVWithNamesAndTypes;
SELECT count() FROM (EXPLAIN PLAN SELECT * FROM view(SELECT NULL, [1], (1, 'a'), 1, 'b', NULL AS n, 2 AS x UNION ALL SELECT NULL, [2], (2, 'b'), 2, 'c', NULL, 3 UNION ALL SELECT NULL, [3], (3, 'c'), 3, 'd', NULL, 4)) WHERE explain LIKE '%Values%';
SELECT `_CAST(NULL, 'Nullable(Nothing)')`, `_CAST([1], 'Array(UInt8)')`, `_CAST((1, 'a'), 'Tuple(UInt8, String)')`, `1`, `'b'`, n, x FROM view(SELECT NULL, [1], (1, 'a'), 1, 'b', NULL AS n, 2 AS x UNION ALL SELECT NULL, [2], (2, 'b'), 2, 'c', NULL, 3 UNION ALL SELECT NULL, [3], (3, 'c'), 3, 'd', NULL, 4) ORDER BY x;
SELECT `NULL` FROM view(SELECT NULL, 1 AS x UNION ALL SELECT NULL, 2 UNION ALL SELECT NULL, 3); -- { serverError UNKNOWN_IDENTIFIER }
