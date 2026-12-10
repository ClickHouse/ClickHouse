-- no element of the ARRAY JOIN is used: the plan reads only the sizes of the array
-- a column that the ARRAY JOIN does not read comes as the subcolumns that the plan reads

SET optimize_functions_to_subcolumns = 1;
SET query_plan_remove_unused_columns = 1;
-- the read columns are in the plan of the query, not in a plan fragment
SET enable_parallel_replicas = 0, serialize_query_plan = 0;

DROP TABLE IF EXISTS t_sizes_plan;
CREATE TABLE t_sizes_plan (id UInt64, arr Array(UInt64), s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sizes_plan VALUES (1, [1, 2, 3], 'a'), (2, [], 'b'), (3, [4], 'c');

SELECT '-- ARRAY JOIN';
SELECT count() FROM t_sizes_plan ARRAY JOIN arr;
SELECT DISTINCT extract(explain, 'arr[.\\w]*') FROM (EXPLAIN header = 1 SELECT count() FROM t_sizes_plan ARRAY JOIN arr) WHERE match(explain, '^\\W*(Header: )?arr\\b');

SELECT '-- arrayJoin';
SELECT count() FROM (SELECT arrayJoin(arr) FROM t_sizes_plan);
SELECT DISTINCT extract(explain, 'arr[.\\w]*') FROM (EXPLAIN header = 1 SELECT count() FROM (SELECT arrayJoin(arr) FROM t_sizes_plan)) WHERE match(explain, '^\\W*(Header: )?arr\\b');

SELECT '-- LEFT ARRAY JOIN';
SELECT count() FROM t_sizes_plan LEFT ARRAY JOIN arr;
SELECT DISTINCT extract(explain, 'arr[.\\w]*') FROM (EXPLAIN header = 1 SELECT count() FROM t_sizes_plan LEFT ARRAY JOIN arr) WHERE match(explain, '^\\W*(Header: )?arr\\b');

SELECT '-- other columns are replicated';
SELECT id, s FROM t_sizes_plan ARRAY JOIN arr ORDER BY id;
SELECT sum(id), arraySort(groupUniqArray(s)) FROM t_sizes_plan LEFT ARRAY JOIN arr;
SELECT DISTINCT extract(explain, 'arr[.\\w]*') FROM (EXPLAIN header = 1 SELECT sum(id) FROM t_sizes_plan ARRAY JOIN arr) WHERE match(explain, '^\\W*(Header: )?arr\\b');

SELECT '-- with a filter on another column';
SELECT count() FROM t_sizes_plan ARRAY JOIN arr WHERE id < 3;
SELECT DISTINCT extract(explain, 'arr[.\\w]*') FROM (EXPLAIN header = 1 SELECT count() FROM t_sizes_plan ARRAY JOIN arr WHERE id < 3) WHERE match(explain, '^\\W*(Header: )?arr\\b');

SELECT '-- an element is used: the array is read';
SELECT sum(x) FROM t_sizes_plan ARRAY JOIN arr AS x;
SELECT DISTINCT extract(explain, 'arr[.\\w]*') FROM (EXPLAIN header = 1 SELECT sum(x) FROM t_sizes_plan ARRAY JOIN arr AS x) WHERE match(explain, '^\\W*(Header: )?arr\\b');

SELECT '-- the array is also used as a whole: the array is read';
SELECT sum(arraySum(arr)) FROM t_sizes_plan ARRAY JOIN arr AS x;
SELECT DISTINCT extract(explain, 'arr[.\\w]*') FROM (EXPLAIN header = 1 SELECT sum(arraySum(arr)) FROM t_sizes_plan ARRAY JOIN arr AS x) WHERE match(explain, '^\\W*(Header: )?arr\\b');

SELECT '-- FINAL of a ReplacingMergeTree';
DROP TABLE IF EXISTS t_sizes_plan_final;
CREATE TABLE t_sizes_plan_final (id UInt64, arr Array(UInt64)) ENGINE = ReplacingMergeTree ORDER BY id;
INSERT INTO t_sizes_plan_final VALUES (1, [1, 2, 3]), (2, []), (3, [4]);
SELECT count() FROM t_sizes_plan_final FINAL ARRAY JOIN arr;
SELECT DISTINCT extract(explain, 'arr[.\\w]*') FROM (EXPLAIN header = 1 SELECT count() FROM t_sizes_plan_final FINAL ARRAY JOIN arr) WHERE match(explain, '^\\W*(Header: )?arr\\b');
DROP TABLE t_sizes_plan_final;

SELECT '-- a subquery';
SELECT count() FROM (SELECT * FROM t_sizes_plan) ARRAY JOIN arr;
SELECT DISTINCT extract(explain, 'arr[.\\w]*') FROM (EXPLAIN header = 1 SELECT count() FROM (SELECT * FROM t_sizes_plan) ARRAY JOIN arr) WHERE match(explain, '^\\W*(Header: )?arr\\b');

SELECT '-- a subcolumn of a column that passes by, and two steps';
DROP TABLE IF EXISTS t_sizes_plan_tuple;
CREATE TABLE t_sizes_plan_tuple (id UInt64, arr Array(UInt64), arr2 Array(String), tup Tuple(a UInt64, b String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sizes_plan_tuple VALUES (1, [1, 2, 3], ['x', 'y'], (10, 'a')), (2, [], ['z'], (20, 'b')), (3, [4], ['u', 'v'], (30, 'c'));
SELECT sum(tup.a) FROM (SELECT * FROM t_sizes_plan_tuple) ARRAY JOIN arr;
SELECT arraySort(groupArray(explain)) FROM (SELECT DISTINCT trim(explain) AS explain FROM (EXPLAIN header = 1 SELECT sum(tup.a) FROM (SELECT * FROM t_sizes_plan_tuple) ARRAY JOIN arr) WHERE match(explain, '^\\W*(Header: )?(arr|tup)[.\\w]* '));
SELECT count(), arraySort(groupUniqArray(y)) FROM (SELECT * FROM t_sizes_plan_tuple) ARRAY JOIN arr AS x ARRAY JOIN arr2 AS y;
SELECT arraySort(groupArray(explain)) FROM (SELECT DISTINCT trim(explain) AS explain FROM (EXPLAIN header = 1 SELECT count(), groupUniqArray(y) FROM (SELECT * FROM t_sizes_plan_tuple) ARRAY JOIN arr AS x ARRAY JOIN arr2 AS y) WHERE match(explain, '^\\W*(Header: )?(arr|tup)[.\\w]* '));
DROP TABLE t_sizes_plan_tuple;

SELECT '-- two arrays in one step, the sizes are still compared';
DROP TABLE IF EXISTS t_sizes_plan_two;
CREATE TABLE t_sizes_plan_two (id UInt64, a Array(UInt64), b Array(UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sizes_plan_two VALUES (1, [1, 2], [3, 4]);
-- the plan removes the sorting of the subquery, then nothing reads y
SET query_plan_remove_redundant_sorting = 1;
SELECT sum(x) FROM (SELECT x FROM t_sizes_plan_two ARRAY JOIN a AS x, b AS y ORDER BY y);
SELECT countIf(explain LIKE '%ARRAY JOIN a, b.size0 (only sizes)%') FROM (EXPLAIN actions = 1 SELECT sum(x) FROM (SELECT x FROM t_sizes_plan_two ARRAY JOIN a AS x, b AS y ORDER BY y));
INSERT INTO t_sizes_plan_two VALUES (2, [1, 2], [3]);
SELECT sum(x) FROM (SELECT x FROM t_sizes_plan_two ARRAY JOIN a AS x, b AS y ORDER BY y); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
DROP TABLE t_sizes_plan_two;

SELECT '-- small blocks';
SELECT count(), sum(id) FROM t_sizes_plan ARRAY JOIN arr SETTINGS max_block_size = 1;
SELECT count(), sum(id) FROM t_sizes_plan LEFT ARRAY JOIN arr SETTINGS max_block_size = 1;

SELECT '-- a plan fragment that has the step';
-- the distributed plan refuses an aggregation with a group by limit, and the test config sets one
SET max_rows_to_group_by = 0;
SELECT count(), sum(id) FROM t_sizes_plan ARRAY JOIN arr SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_fallback_to_local_execution = 0;
SELECT count(), sum(id) FROM t_sizes_plan LEFT ARRAY JOIN arr SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_fallback_to_local_execution = 0;
SELECT countIf(explain LIKE '%ARRAY JOIN arr.size0 (only sizes)%') FROM (EXPLAIN actions = 1 SELECT count(), sum(id) FROM t_sizes_plan ARRAY JOIN arr SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_fallback_to_local_execution = 0);

DROP TABLE t_sizes_plan;
