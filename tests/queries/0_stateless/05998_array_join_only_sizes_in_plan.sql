-- no element of the ARRAY JOIN is used: the plan reads only the sizes of the array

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

SELECT '-- FINAL: the array is read';
DROP TABLE IF EXISTS t_sizes_plan_final;
CREATE TABLE t_sizes_plan_final (id UInt64, arr Array(UInt64)) ENGINE = ReplacingMergeTree ORDER BY id;
INSERT INTO t_sizes_plan_final VALUES (1, [1, 2, 3]), (2, []), (3, [4]);
SELECT count() FROM t_sizes_plan_final FINAL ARRAY JOIN arr;
SELECT DISTINCT extract(explain, 'arr[.\\w]*') FROM (EXPLAIN header = 1 SELECT count() FROM t_sizes_plan_final FINAL ARRAY JOIN arr) WHERE match(explain, '^\\W*(Header: )?arr\\b');
DROP TABLE t_sizes_plan_final;

SELECT '-- small blocks';
SELECT count(), sum(id) FROM t_sizes_plan ARRAY JOIN arr SETTINGS max_block_size = 1;
SELECT count(), sum(id) FROM t_sizes_plan LEFT ARRAY JOIN arr SETTINGS max_block_size = 1;

DROP TABLE t_sizes_plan;
