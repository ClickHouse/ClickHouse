-- A chain of `UNION ALL` / `UNION DISTINCT` of queries that select only literals is replaced
-- by a single query from the `values` table function, which is seen in `EXPLAIN QUERY TREE`.
-- `EXPLAIN SYNTAX` with `run_query_tree_passes` writes the query tree as a query again: a replaced chain
-- is written as the chain of literals, and the queries of a chain that is not replaced are resolved one by one,
-- so each of them reads `system.one` there.

SET optimize_min_union_of_constants_chain_length = 3;

SELECT '-- UNION ALL';
EXPLAIN QUERY TREE
SELECT 1 AS id, 'a' AS name UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, 'c';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS id, 'a' AS name UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, 'c';

SELECT '-- UNION DISTINCT';
EXPLAIN QUERY TREE
SELECT 1 AS id, 'a' AS name UNION DISTINCT SELECT 2, 'b' UNION DISTINCT SELECT 1, 'a';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS id, 'a' AS name UNION DISTINCT SELECT 2, 'b' UNION DISTINCT SELECT 1, 'a';

SELECT '-- One column';
EXPLAIN QUERY TREE
SELECT 'a' AS name UNION ALL SELECT 'b' UNION ALL SELECT 'c';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 'a' AS name UNION ALL SELECT 'b' UNION ALL SELECT 'c';

SELECT '-- The names of the columns are the names in the first query';
EXPLAIN QUERY TREE
SELECT 1, 'a' AS x, NULL UNION ALL SELECT 2 AS y, 'b', 3 UNION ALL SELECT 4, 'c' AS z, 5;
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1, 'a' AS x, NULL UNION ALL SELECT 2 AS y, 'b', 3 UNION ALL SELECT 4, 'c' AS z, 5;

SELECT '-- The type of a column is the common type of its values';
EXPLAIN QUERY TREE
SELECT 1 AS a, 1 AS b, [] AS c, (1, 'a') AS d UNION ALL SELECT 1000, 1.5, [1], (-1, NULL) UNION ALL SELECT -1, NULL, [NULL, 300], (65536, 'b');
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS a, 1 AS b, [] AS c, (1, 'a') AS d UNION ALL SELECT 1000, 1.5, [1], (-1, NULL) UNION ALL SELECT -1, NULL, [NULL, 300], (65536, 'b');

SELECT '-- A column of the chain that is named as a column of the table function';
EXPLAIN QUERY TREE
SELECT 1 AS c2, 2 AS c1 UNION ALL SELECT 3, 4 UNION ALL SELECT 5, 6;
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS c2, 2 AS c1 UNION ALL SELECT 3, 4 UNION ALL SELECT 5, 6;

SELECT '-- Parentheses, and the settings of the chain';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
(SELECT 1 AS x) UNION ALL (SELECT 2) UNION ALL (SELECT 3) SETTINGS max_threads = 1;

SELECT '-- In a subquery, with a list of column aliases, in IN';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT x, a, b
FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) AS t, (SELECT 1, 'a' UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, 'c') AS u (a, b)
WHERE x IN (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 4) AND a = x;

SELECT '-- A part of a chain';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3 UNION DISTINCT SELECT 3 UNION ALL SELECT number FROM numbers(2);

SELECT '-- Not replaced: the chain is too short';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS x UNION ALL SELECT 2;

SELECT '-- Not replaced: the optimization is disabled';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3 SETTINGS optimize_min_union_of_constants_chain_length = 0;

SELECT '-- Not replaced: not only literals';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 1 + 2;

SELECT '-- Not replaced: a query has something besides the list of literals';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3 WHERE 1;
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT DISTINCT 3;
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3 FROM system.one;

SELECT '-- Not replaced: the common type is Variant';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 'a';

SELECT '-- Not replaced: Bool and UInt8 are not converted to each other by UNION';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT true AS x UNION ALL SELECT false UNION ALL SELECT 2;

SELECT '-- Not replaced: columns with the same name';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1, 1 UNION ALL SELECT 2, 3 UNION ALL SELECT 4, 5;

SELECT '-- Not replaced: INTERSECT and EXCEPT';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS x INTERSECT SELECT 1 INTERSECT SELECT 1;
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS x EXCEPT SELECT 2 EXCEPT SELECT 3;

SELECT '-- The errors are the same';
SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3, 4; -- { serverError UNION_ALL_RESULT_STRUCTURES_MISMATCH }
SELECT 1 AS x, 2 AS x UNION ALL SELECT 3, 4 UNION ALL SELECT 5, 6; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
SELECT 1 AS x, 2 AS y UNION ALL SELECT 3 AS z, 4 AS z UNION ALL SELECT 5, 6; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }
SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 'a' SETTINGS use_variant_as_common_type = 0; -- { serverError NO_COMMON_TYPE }

SELECT '-- The rows are read in several streams, as the queries of a chain are: what is done with every row next is done in parallel';
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT x FROM (SELECT 3 AS x UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 0 UNION ALL SELECT 4) SETTINGS max_threads = 3, max_threads_min_free_memory_per_thread = 0) WHERE explain LIKE '%UnionOfConstants%' SETTINGS max_rows_to_sort = 0, max_bytes_to_sort = 0, max_rows_to_group_by = 0, max_rows_in_distinct = 0, max_bytes_in_distinct = 0;
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT x FROM (SELECT 3 AS x UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 0 UNION ALL SELECT 4) SETTINGS max_threads = 8, max_threads_min_free_memory_per_thread = 0) WHERE explain LIKE '%UnionOfConstants%' SETTINGS max_rows_to_sort = 0, max_bytes_to_sort = 0, max_rows_to_group_by = 0, max_rows_in_distinct = 0, max_bytes_in_distinct = 0;
SELECT x, y FROM (SELECT 3 AS x, 'c' AS y UNION ALL SELECT 1, 'a' UNION ALL SELECT 2, 'b' UNION ALL SELECT 0, 'z') ORDER BY x SETTINGS max_threads = 3;

SELECT '-- In one stream the rows are in the order of the queries';
SELECT 3 AS x, 'c' AS y UNION ALL SELECT 1, 'a' UNION ALL SELECT 2, 'b' UNION ALL SELECT 0, 'z' SETTINGS max_threads = 1;

SELECT '-- INSERT ... SELECT, a view';
CREATE TABLE t_union_values (id UInt64, name String, value Nullable(Float64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_union_values SELECT 3, 'c', NULL UNION ALL SELECT 1, 'a', 1.5 UNION ALL SELECT 2, 'b', 2;
SELECT * FROM t_union_values ORDER BY id;

CREATE VIEW v_union_values AS SELECT 1 AS id, 'a' AS name UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, 'c';
SELECT * FROM v_union_values ORDER BY id;
SELECT name FROM v_union_values WHERE id = 2;

DROP VIEW v_union_values;
DROP TABLE t_union_values;

SELECT '-- A subquery is sent to a remote server';
SELECT dummy, x FROM remote('127.0.0.{1,2}', system.one) AS o
INNER JOIN (SELECT 0 AS d, 'a' AS x UNION ALL SELECT 0, 'b' UNION ALL SELECT 1, 'c') AS j ON o.dummy = j.d
ORDER BY ALL;
SELECT count() FROM remote('127.0.0.{1,2}', system.one) WHERE dummy IN (SELECT 0 UNION ALL SELECT 1 UNION ALL SELECT 2);
SELECT * FROM remote('127.0.0.2', view(SELECT 1 AS id, 'a' AS name UNION ALL SELECT 2, NULL UNION ALL SELECT 300, 'c')) ORDER BY id;

SELECT '-- A read-only query';
SELECT * FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) ORDER BY x SETTINGS readonly = 1;

SELECT '-- An alias from WITH of an outer query that is named as a column of the table function';
WITH 99 AS c1 SELECT arraySort(groupArray(a)) FROM (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3);
WITH 99 AS c1, 'x' AS c2 SELECT arraySort(groupArray((a, b))), c1, c2 FROM (SELECT 1 AS a, 'a' AS b UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, 'c');

SELECT '-- Not replaced: the aliases from WITH of the outer queries are visible in the inner queries';
SET enable_scopes_for_with_statement = 0;
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3;
WITH 99 AS c1 SELECT arraySort(groupArray(a)) FROM (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3);
WITH 99 AS c1, 'x' AS c2 SELECT arraySort(groupArray((a, b))), c1, c2 FROM (SELECT 1 AS a, 'a' AS b UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, 'c');
WITH 99 AS c1 SELECT arraySort(groupArray(a)) FROM (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3 SETTINGS enable_scopes_for_with_statement = 1);
SET enable_scopes_for_with_statement = 1;
WITH 99 AS c1 SELECT arraySort(groupArray(a)) FROM (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3 SETTINGS enable_scopes_for_with_statement = 0);

SELECT '-- The limits on reading do not apply to the constants, as they do not apply to queries with no FROM';
SELECT count() FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) SETTINGS max_rows_to_read = 2;
SELECT count() FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3 SETTINGS max_rows_to_read = 0) SETTINGS max_rows_to_read = 2;
SELECT count() FROM (SELECT * FROM (SELECT * FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) SETTINGS max_rows_to_read = 0) SETTINGS max_rows_to_read = 2);
WITH t AS (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) SELECT count() FROM (SELECT * FROM t SETTINGS max_rows_to_read = 2);
SELECT count() FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) SETTINGS max_bytes_to_read = 2;
SELECT 1 IN (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3) SETTINGS max_rows_to_read = 2;
SELECT (SELECT sum(x) FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3)) SETTINGS max_rows_to_read = 2;
SELECT x FROM (SELECT 1 AS x UNION DISTINCT SELECT 2 UNION DISTINCT SELECT 1) ORDER BY x SETTINGS max_rows_to_read = 2;
SELECT '-- They apply to the table function that is written in the query';
SELECT count() FROM values('x UInt8', 1, 2, 3) SETTINGS max_rows_to_read = 2; -- { serverError TOO_MANY_ROWS }

SELECT '-- Not replaced: the single query would read more columns than max_columns_to_read';
SELECT sum(x + y) FROM (SELECT 1 AS x, 2 AS y UNION ALL SELECT 2, 3 UNION ALL SELECT 3, 4 SETTINGS max_columns_to_read = 1);

SELECT '-- The constants are counted as the rows of system.one that the queries with no FROM read: one byte for a row';
SELECT count() FROM numbers(3) WHERE number IN (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3) SETTINGS max_rows_to_read = 6;
SELECT count() FROM numbers(3) WHERE number IN (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3) SETTINGS max_rows_to_read = 5; -- { serverError TOO_MANY_ROWS }
SELECT sum(length(s)) + sum(number) FROM numbers(2) CROSS JOIN (SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' AS s UNION ALL SELECT 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' UNION ALL SELECT 'cccccccccccccccccccccccccccccccc') SETTINGS max_bytes_to_read = 64, max_threads = 1;
SELECT count() FROM numbers(3) WHERE toString(number) IN (SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' UNION ALL SELECT 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' UNION ALL SELECT '1') SETTINGS max_bytes_to_read = 27;
SELECT count() FROM numbers(3) WHERE toString(number) IN (SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' UNION ALL SELECT 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' UNION ALL SELECT '1') SETTINGS max_bytes_to_read = 26; -- { serverError TOO_MANY_BYTES }

SELECT '-- The same rows in the table function that is written in the query are read as they are, whichever is read first';
SELECT count(), sum(length(x)) FROM (SELECT x FROM (SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' AS x UNION ALL SELECT 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' UNION ALL SELECT 'cccccccccccccccccccccccccccccccc') UNION ALL SELECT c1 FROM values('c1 String', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb', 'cccccccccccccccccccccccccccccccc'));
SELECT x FROM (SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' AS x UNION ALL SELECT 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' UNION ALL SELECT 'cccccccccccccccccccccccccccccccc') UNION ALL SELECT c1 FROM values('c1 String', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb', 'cccccccccccccccccccccccccccccccc') FORMAT Null SETTINGS max_bytes_to_read = 64, max_threads = 1; -- { serverError TOO_MANY_BYTES }
SELECT c1 FROM values('c1 String', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb', 'cccccccccccccccccccccccccccccccc') UNION ALL SELECT x FROM (SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' AS x UNION ALL SELECT 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' UNION ALL SELECT 'cccccccccccccccccccccccccccccccc') FORMAT Null SETTINGS max_bytes_to_read = 64, max_threads = 1; -- { serverError TOO_MANY_BYTES }

SELECT '-- Not replaced: a filter of system.one filters the rows of the queries with no FROM';
SELECT count() FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) SETTINGS additional_table_filters = {'system.one': 'dummy != 0'};
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3 SETTINGS additional_table_filters = {'system.one': 'dummy != 0'};

SELECT '-- Not replaced: the filter of the result is applied to the result of the chain, with the names of the columns of its first query';
SELECT 1 AS x, 2 AS y UNION ALL SELECT 5 AS y, 1 AS x UNION ALL SELECT 3 AS x, 3 AS y SETTINGS additional_result_filter = 'x = 5 AND y = 1';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS x UNION ALL SELECT 2 AS x UNION ALL SELECT 3 AS x SETTINGS additional_result_filter = 'x != 2';

SELECT '-- The limits on sorting are checked for every stream of data, and every query of a chain is a stream of one row. With such a limit, so is every row of a replaced chain';
SELECT x FROM (SELECT 3 AS x UNION ALL SELECT 1 UNION ALL SELECT 2) ORDER BY x SETTINGS max_rows_to_sort = 2, max_threads = 1;
SELECT x FROM (SELECT 3 AS x UNION ALL SELECT 1 UNION ALL SELECT 2) ORDER BY x SETTINGS max_bytes_to_sort = 2, max_threads = 1;
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT x FROM (SELECT 3 AS x UNION ALL SELECT 1 UNION ALL SELECT 2) ORDER BY x SETTINGS max_rows_to_sort = 2;
SELECT '-- The limits are checked after what the query around the chain does with a row';
SELECT length(y) FROM (SELECT repeat(x, 100) AS y FROM (SELECT 'a' AS x UNION ALL SELECT 'b' UNION ALL SELECT 'c') ORDER BY y) SETTINGS max_bytes_to_sort = 200, max_threads = 1;
SELECT count() FROM (SELECT x, arrayJoin(range(4)) AS y FROM (SELECT 'a' AS x UNION ALL SELECT 'b' UNION ALL SELECT 'c') ORDER BY x, y) SETTINGS max_rows_to_sort = 6, max_threads = 1;
SELECT '-- A limit of the query around the chain is kept even if the chain itself has none';
SELECT x FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3 SETTINGS max_rows_to_sort = 0) ORDER BY x SETTINGS max_rows_to_sort = 2, max_threads = 1;
SELECT '-- And so is a limit of a query between the chain and the outermost query';
SELECT x FROM (SELECT x FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3 SETTINGS max_rows_to_sort = 0) ORDER BY x SETTINGS max_rows_to_sort = 2) SETTINGS max_threads = 1;
SELECT x FROM (SELECT x FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3 SETTINGS max_bytes_to_sort = 0) ORDER BY x SETTINGS max_bytes_to_sort = 2) SETTINGS max_threads = 1;
SELECT count() FROM (SELECT x, arrayJoin(range(4)) AS y FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3 SETTINGS max_rows_to_sort = 0) ORDER BY x, y SETTINGS max_rows_to_sort = 6) SETTINGS max_threads = 1;
SELECT trimLeft(explain) FROM (EXPLAIN PIPELINE SELECT x FROM (SELECT x FROM (SELECT 3 AS x UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 0 UNION ALL SELECT 4 SETTINGS max_rows_to_sort = 0) ORDER BY x SETTINGS max_rows_to_sort = 2) SETTINGS max_threads = 3, max_threads_min_free_memory_per_thread = 0) WHERE explain LIKE '%UnionOfConstants%' SETTINGS max_rows_to_sort = 0, max_bytes_to_sort = 0;
SELECT '-- And so is a limit of a query that reads a common table expression of the chain, far from where it is written';
WITH t AS (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) SELECT x FROM (SELECT x FROM t ORDER BY x SETTINGS max_rows_to_sort = 2) SETTINGS max_threads = 1, max_rows_to_sort = 0, max_bytes_to_sort = 0;
WITH t AS (SELECT 'a' AS x UNION ALL SELECT 'b' UNION ALL SELECT 'c') SELECT length(y) FROM (SELECT repeat(x, 100) AS y FROM t ORDER BY y SETTINGS max_bytes_to_sort = 200) SETTINGS max_threads = 1, max_rows_to_sort = 0, max_bytes_to_sort = 0;
WITH t AS (SELECT 'a' AS x UNION ALL SELECT 'b' UNION ALL SELECT 'c') SELECT count() FROM (SELECT x, arrayJoin(range(4)) AS y FROM t ORDER BY x, y SETTINGS max_rows_to_sort = 6) SETTINGS max_threads = 1, max_rows_to_sort = 0, max_bytes_to_sort = 0;
WITH t AS (SELECT 'a' AS x UNION ALL SELECT 'b' UNION ALL SELECT 'c') SELECT count() FROM (SELECT x, y FROM t ARRAY JOIN range(4) AS y ORDER BY x, y SETTINGS max_rows_to_sort = 6) SETTINGS max_threads = 1, max_rows_to_sort = 0, max_bytes_to_sort = 0;
SELECT '-- And so is a limit of a query around a view of the chain, which is built on its own when the view is read';
SELECT x FROM (SELECT x FROM view(SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) SETTINGS max_rows_to_sort = 0) ORDER BY x SETTINGS max_threads = 1, max_rows_to_sort = 2;
CREATE VIEW v_union_values_sort AS SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8
    UNION ALL SELECT 9 UNION ALL SELECT 10 UNION ALL SELECT 11 UNION ALL SELECT 12 UNION ALL SELECT 13 UNION ALL SELECT 14 UNION ALL SELECT 15 UNION ALL SELECT 16;
SELECT count(), sum(x) FROM (SELECT x FROM (SELECT x FROM v_union_values_sort SETTINGS max_rows_to_sort = 0) ORDER BY x) SETTINGS max_threads = 1, max_rows_to_sort = 8, optimize_min_union_of_constants_chain_length = 16;
SELECT count() FROM (SELECT x, arrayJoin(range(4)) AS y FROM (SELECT x FROM v_union_values_sort SETTINGS max_rows_to_sort = 0) ORDER BY x, y SETTINGS max_rows_to_sort = 6) SETTINGS max_threads = 1, max_rows_to_sort = 0, max_bytes_to_sort = 0;
DROP VIEW v_union_values_sort;
SELECT '-- So are the limits on GROUP BY and DISTINCT: every stream is aggregated in a hash table of its own';
SELECT x, count() FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) GROUP BY x ORDER BY x SETTINGS max_rows_to_group_by = 2, max_threads = 1, max_rows_to_sort = 0, max_bytes_to_sort = 0, max_rows_in_distinct = 0, max_bytes_in_distinct = 0;
SELECT count() FROM (SELECT x, y FROM (SELECT 'a' AS x UNION ALL SELECT 'b' UNION ALL SELECT 'c') ARRAY JOIN range(4) AS y GROUP BY x, y) SETTINGS max_rows_to_group_by = 9, max_threads = 1, max_rows_to_sort = 0, max_bytes_to_sort = 0, max_rows_in_distinct = 0, max_bytes_in_distinct = 0;
WITH t AS (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) SELECT x, count() FROM (SELECT x FROM t SETTINGS max_rows_to_group_by = 0) GROUP BY x ORDER BY x SETTINGS max_rows_to_group_by = 2, max_threads = 1, max_rows_to_sort = 0, max_bytes_to_sort = 0, max_rows_in_distinct = 0, max_bytes_in_distinct = 0;
