-- no element of the ARRAY JOIN is used: the query must read only the sizes of the array.

SET enable_parallel_replicas = 0;
SET serialize_query_plan = 0;
SET optimize_functions_to_subcolumns = 1;

DROP TABLE IF EXISTS t_sizes;
CREATE TABLE t_sizes (id UInt64, arr Array(UInt64), m Map(String, UInt64), nst Nested(x UInt64, y String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sizes VALUES (1, [1, 2, 3], {'a': 1}, [1, 2], ['a', 'b']), (2, [], {}, [], []), (3, [4], {'b': 2, 'c': 3}, [3], ['c']);

SELECT '-- count';
SELECT count() FROM t_sizes ARRAY JOIN arr;
SELECT extract(explain, 'arr[.\\w]*') FROM (EXPLAIN header = 1 SELECT count() FROM t_sizes ARRAY JOIN arr) WHERE match(explain, '^\\W*(Header: )?arr\\b');

SELECT '-- alias';
SELECT count() FROM t_sizes ARRAY JOIN arr AS x;
SELECT extract(explain, 'arr[.\\w]*') FROM (EXPLAIN header = 1 SELECT count() FROM t_sizes ARRAY JOIN arr AS x) WHERE match(explain, '^\\W*(Header: )?arr\\b');

SELECT '-- LEFT ARRAY JOIN';
SELECT count() FROM t_sizes LEFT ARRAY JOIN arr;
SELECT extract(explain, 'arr[.\\w]*') FROM (EXPLAIN header = 1 SELECT count() FROM t_sizes LEFT ARRAY JOIN arr) WHERE match(explain, '^\\W*(Header: )?arr\\b');

SELECT '-- another column of the row';
SELECT id FROM t_sizes ARRAY JOIN arr ORDER BY id;
SELECT id FROM t_sizes LEFT ARRAY JOIN arr ORDER BY id;
SELECT extract(explain, 'arr[.\\w]*') FROM (EXPLAIN header = 1 SELECT id FROM t_sizes ARRAY JOIN arr) WHERE match(explain, '^\\W*(Header: )?arr\\b');

SELECT '-- Map';
SELECT count() FROM t_sizes ARRAY JOIN m AS kv;
SELECT extract(explain, 'm[.\\w]*') FROM (EXPLAIN header = 1 SELECT count() FROM t_sizes ARRAY JOIN m AS kv) WHERE match(explain, '^\\W*(Header: )?m\\b');

SELECT '-- Nested';
SELECT count() FROM t_sizes ARRAY JOIN nst;
SELECT extract(explain, 'nst[.\\w]*') FROM (EXPLAIN header = 1 SELECT count() FROM t_sizes ARRAY JOIN nst) WHERE match(explain, '^\\W*(Header: )?nst\\b');

SELECT '-- two ARRAY JOINs';
SELECT count() FROM t_sizes ARRAY JOIN arr AS x ARRAY JOIN m AS kv;
SELECT extract(explain, '(?:arr|m)[.\\w]*') FROM (EXPLAIN header = 1 SELECT count() FROM t_sizes ARRAY JOIN arr AS x ARRAY JOIN m AS kv) WHERE match(explain, '^\\W*(Header: )?(arr|m)\\b') ORDER BY 1;

SELECT '-- the query uses the element';
SELECT sum(x) FROM t_sizes ARRAY JOIN arr AS x;
SELECT extract(explain, 'arr[.\\w]*') FROM (EXPLAIN header = 1 SELECT sum(x) FROM t_sizes ARRAY JOIN arr AS x) WHERE match(explain, '^\\W*(Header: )?arr\\b');

SELECT '-- the query uses the array';
SELECT sum(arraySum(arr)) FROM t_sizes ARRAY JOIN arr AS x;
SELECT extract(explain, 'arr[.\\w]*') FROM (EXPLAIN header = 1 SELECT sum(arraySum(arr)) FROM t_sizes ARRAY JOIN arr AS x) WHERE match(explain, '^\\W*(Header: )?arr\\b');

SELECT '-- the query reads the array: the ARRAY JOIN expression does not change';
SELECT arr FROM t_sizes ARRAY JOIN arr AS x ORDER BY arr;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT arr FROM t_sizes ARRAY JOIN arr AS x) WHERE explain LIKE '%arrayWithConstant%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT sum(arraySum(arr)) FROM t_sizes ARRAY JOIN arr AS x) WHERE explain LIKE '%arrayWithConstant%';
SELECT m FROM t_sizes ARRAY JOIN m AS kv ORDER BY toString(m);
SELECT count() FROM (EXPLAIN QUERY TREE SELECT m FROM t_sizes ARRAY JOIN m AS kv) WHERE explain LIKE '%arrayWithConstant%';
SELECT nst.x FROM t_sizes ARRAY JOIN nst AS n ORDER BY toString(nst.x);
SELECT count() FROM (EXPLAIN QUERY TREE SELECT nst.x FROM t_sizes ARRAY JOIN nst AS n) WHERE explain LIKE '%arrayWithConstant%';

SELECT '-- not a table column';
SELECT count() FROM (SELECT arr FROM t_sizes) ARRAY JOIN arr;
SELECT count() FROM t_sizes ARRAY JOIN range(id) AS x;

SELECT '-- remote';
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_sizes) ARRAY JOIN arr;

SELECT '-- Merge';
SELECT count() FROM merge(currentDatabase(), '^t_sizes$') ARRAY JOIN arr;

DROP TABLE t_sizes;

SELECT '-- FINAL';
DROP TABLE IF EXISTS t_sizes_final;
CREATE TABLE t_sizes_final (id UInt64, arr Array(UInt64)) ENGINE = ReplacingMergeTree ORDER BY id;
SYSTEM STOP MERGES t_sizes_final;
INSERT INTO t_sizes_final VALUES (1, [1, 2, 3]);
INSERT INTO t_sizes_final VALUES (1, [4]);
SELECT count() FROM t_sizes_final FINAL ARRAY JOIN arr;
DROP TABLE t_sizes_final;

SELECT '-- FINAL of a value-combining engine: the ARRAY JOIN expression does not change';
DROP TABLE IF EXISTS t_sizes_summing;
CREATE TABLE t_sizes_summing (id UInt64, arr Array(UInt64), v UInt64) ENGINE = SummingMergeTree ORDER BY id;
INSERT INTO t_sizes_summing VALUES (1, [1, 2, 3], 1), (2, [4], 1);
SELECT count() FROM t_sizes_summing FINAL ARRAY JOIN arr;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_sizes_summing FINAL ARRAY JOIN arr) WHERE explain LIKE '%arrayWithConstant%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_sizes_summing ARRAY JOIN arr) WHERE explain LIKE '%arrayWithConstant%';
DROP TABLE t_sizes_summing;

SELECT '-- the array is the sorting key';
DROP TABLE IF EXISTS t_sizes_key;
CREATE TABLE t_sizes_key (arr Array(UInt64)) ENGINE = MergeTree ORDER BY arr;
INSERT INTO t_sizes_key VALUES ([1, 2, 3]), ([]), ([4]);
SELECT count() FROM t_sizes_key ARRAY JOIN arr;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_sizes_key ARRAY JOIN arr) WHERE explain LIKE '%arrayWithConstant%';
DROP TABLE t_sizes_key;

SELECT '-- optimize_functions_to_subcolumns = 0: the ARRAY JOIN expression does not change';
DROP TABLE IF EXISTS t_sizes_off;
CREATE TABLE t_sizes_off (id UInt64, arr Array(UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sizes_off VALUES (1, [1, 2, 3]), (2, []), (3, [4]);
SELECT count() FROM t_sizes_off ARRAY JOIN arr SETTINGS optimize_functions_to_subcolumns = 0;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_sizes_off ARRAY JOIN arr SETTINGS optimize_functions_to_subcolumns = 0) WHERE explain LIKE '%arrayWithConstant%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM (SELECT id FROM t_sizes_off ARRAY JOIN arr SETTINGS optimize_functions_to_subcolumns = 0)) WHERE explain LIKE '%arrayWithConstant%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_sizes_off ARRAY JOIN arr) WHERE explain LIKE '%arrayWithConstant%';
DROP TABLE t_sizes_off;

SELECT '-- a view does not read the sizes subcolumn: the ARRAY JOIN expression does not change';
DROP TABLE IF EXISTS t_sizes_base;
DROP VIEW IF EXISTS v_sizes;
CREATE TABLE t_sizes_base (id UInt64, arr Array(UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sizes_base VALUES (1, [1, 2, 3]), (2, []), (3, [4]);
CREATE VIEW v_sizes AS SELECT id, arr FROM t_sizes_base;
SELECT count() FROM v_sizes ARRAY JOIN arr;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM v_sizes ARRAY JOIN arr) WHERE explain LIKE '%arrayWithConstant%';
DROP VIEW v_sizes;
DROP TABLE t_sizes_base;

SELECT '-- more than 10^9 elements in a block';
DROP TABLE IF EXISTS t_sizes_big;
CREATE TABLE t_sizes_big (arr Array(Tuple())) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;
INSERT INTO t_sizes_big SELECT arrayWithConstant(600000000 + number, ()) FROM numbers(2) SETTINGS max_block_size = 1;
OPTIMIZE TABLE t_sizes_big FINAL;
SELECT count() FROM (SELECT 1 FROM t_sizes_big ARRAY JOIN arr LIMIT 3) SETTINGS max_threads = 1, max_block_size = 65409, preferred_block_size_bytes = 0;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT 1 FROM t_sizes_big ARRAY JOIN arr) WHERE explain LIKE '%arrayWithConstant%';
SELECT count() FROM (SELECT 1 FROM t_sizes_big ARRAY JOIN arrayWithConstant(length(arr), ()) AS x LIMIT 3) SETTINGS max_threads = 1, max_block_size = 65409, preferred_block_size_bytes = 0; -- { serverError TOO_LARGE_ARRAY_SIZE }
DROP TABLE t_sizes_big;

SELECT '-- arrayWithConstant in SQL limits the elements of zero bytes';
SELECT sum(length(arrayWithConstant(20000 + number % 2, ()))) FROM numbers(100000) SETTINGS max_block_size = 100000; -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT sum(length(arrayWithConstant(20000 + number % 2, 1))) FROM numbers(100000) SETTINGS max_block_size = 100000; -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT arrayWithConstant(materialize(9223372036854775807), ()) FROM numbers(3) SETTINGS max_block_size = 10 FORMAT Null; -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT length(arrayConcat(arrayWithConstant(9223372036854775807, ()), arrayWithConstant(9223372036854775807, ()), [(), ()])); -- { serverError TOO_LARGE_ARRAY_SIZE }
