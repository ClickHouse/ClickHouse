-- nothing reads the elements of an array joined column: only the sizes of the array are read

SET query_plan_remove_unused_columns = 1, query_plan_remove_unused_subcolumns = 1, query_plan_remove_redundant_sorting = 1;
-- the read columns are in the plan of the query, not in a plan fragment
SET enable_parallel_replicas = 0, serialize_query_plan = 0;

DROP TABLE IF EXISTS t_sizes;
CREATE TABLE t_sizes (id UInt64, arr Array(UInt64), arr2 Array(String), tup Tuple(a UInt64, b String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sizes VALUES (1, [1, 2, 3], ['x', 'y', 'z'], (10, 'a')), (2, [], [], (20, 'b')), (3, [4], ['u', 'v'], (30, 'c'));

SELECT count() FROM t_sizes ARRAY JOIN arr;
SELECT count() FROM t_sizes LEFT ARRAY JOIN arr SETTINGS max_block_size = 1;
SELECT count() FROM (SELECT arrayJoin(arr) FROM t_sizes);
-- a subquery, two steps, and a subcolumn of a column that passes by
SELECT sum(id), sum(tup.a), arraySort(groupUniqArray(y)) FROM (SELECT * FROM t_sizes) ARRAY JOIN arr AS x ARRAY JOIN arr2 AS y;
-- the array is also used as a whole
SELECT sum(arraySum(arr)) FROM t_sizes ARRAY JOIN arr AS x;
-- a plan fragment that has the step
SELECT count(), sum(id) FROM t_sizes ARRAY JOIN arr SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_fallback_to_local_execution = 0, max_rows_to_group_by = 0;
-- nothing reads y once the sorting is removed, the sizes are still compared
SELECT sum(x) FROM (SELECT x FROM t_sizes ARRAY JOIN arr AS x, arr2 AS y ORDER BY y); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
-- a column that passes by is still read lazily through the step
SELECT l.tup FROM t_sizes AS l ARRAY JOIN arr INNER JOIN t_sizes AS r ON l.id = r.id ORDER BY r.tup.a DESC LIMIT 2 SETTINGS query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 10;
SELECT count() FROM (EXPLAIN actions = 1 SELECT l.tup FROM t_sizes AS l ARRAY JOIN arr INNER JOIN t_sizes AS r ON l.id = r.id ORDER BY r.tup.a DESC LIMIT 2 SETTINGS query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 10) WHERE explain LIKE '%Lazily read columns: tup%' OR explain LIKE '%ARRAY JOIN arr.size0 (only sizes)%';

SELECT '-- the columns that the plan reads';
SELECT arraySort(groupUniqArray(extract(explain, '(?:arr2?|tup)[.\\w]*'))) FROM (EXPLAIN header = 1 SELECT count() FROM t_sizes ARRAY JOIN arr) WHERE match(explain, '^\\W*(Header: )?(arr2?|tup)\\b');
SELECT arraySort(groupUniqArray(extract(explain, '(?:arr2?|tup)[.\\w]*'))) FROM (EXPLAIN header = 1 SELECT count() FROM (SELECT arrayJoin(arr) FROM t_sizes)) WHERE match(explain, '^\\W*(Header: )?(arr2?|tup)\\b');
SELECT arraySort(groupUniqArray(extract(explain, '(?:arr2?|tup)[.\\w]*'))) FROM (EXPLAIN header = 1 SELECT sum(id), sum(tup.a), groupUniqArray(y) FROM (SELECT * FROM t_sizes) ARRAY JOIN arr AS x ARRAY JOIN arr2 AS y) WHERE match(explain, '^\\W*(Header: )?(arr2?|tup)\\b');
SELECT arraySort(groupUniqArray(extract(explain, '(?:arr2?|tup)[.\\w]*'))) FROM (EXPLAIN header = 1 SELECT sum(arraySum(arr)) FROM t_sizes ARRAY JOIN arr AS x) WHERE match(explain, '^\\W*(Header: )?(arr2?|tup)\\b');
SELECT arraySort(groupUniqArray(extract(explain, '(?:arr2?|tup)[.\\w]*'))) FROM (EXPLAIN header = 1 SELECT sum(x) FROM (SELECT x FROM t_sizes ARRAY JOIN arr AS x, arr2 AS y ORDER BY y)) WHERE match(explain, '^\\W*(Header: )?(arr2?|tup)\\b');

DROP TABLE t_sizes;
