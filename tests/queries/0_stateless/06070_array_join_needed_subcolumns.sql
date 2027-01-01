-- nothing reads the elements of an array joined column: only the sizes of the array are read

SET query_plan_remove_unused_columns = 1, query_plan_remove_unused_subcolumns = 1, query_plan_remove_redundant_sorting = 1;
SET query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 10;
SET enable_parallel_replicas = 0, serialize_query_plan = 0;

DROP TABLE IF EXISTS t_sizes;
CREATE TABLE t_sizes (id UInt64, arr Array(UInt64), arr2 Array(String), tup Tuple(a UInt64, b String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sizes VALUES (1, [1, 2, 3], ['x', 'y', 'z'], (10, 'a')), (2, [], [], (20, 'b')), (3, [4], ['u', 'v'], (30, 'c'));

SELECT count() FROM t_sizes LEFT ARRAY JOIN arr SETTINGS max_block_size = 1;
SELECT count() FROM (SELECT arrayJoin(arr) FROM t_sizes);
SELECT sum(id), sum(tup.a), arraySort(groupUniqArray(y)) FROM (SELECT * FROM t_sizes) ARRAY JOIN arr AS x ARRAY JOIN arr2 AS y;
SELECT sum(arraySum(arr)) FROM t_sizes ARRAY JOIN arr AS x;
SELECT count(), sum(id) FROM t_sizes ARRAY JOIN arr SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_fallback_to_local_execution = 0, max_rows_to_group_by = 0;
SELECT sum(x) FROM (SELECT x FROM t_sizes ARRAY JOIN arr AS x, arr2 AS y ORDER BY y); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT l.tup FROM t_sizes AS l ARRAY JOIN arr INNER JOIN t_sizes AS r ON l.id = r.id ORDER BY r.tup.a DESC LIMIT 2;
SELECT id, arr2 FROM t_sizes ARRAY JOIN arr WHERE id % 2 = 1 ORDER BY id % 2, id LIMIT 3;

-- the columns that the plan reads, also with a lazy read through the step
SELECT trimLeft(explain) FROM (EXPLAIN actions = 1 SELECT sum(id), sum(tup.a), groupUniqArray(y) FROM (SELECT * FROM t_sizes) ARRAY JOIN arr AS x ARRAY JOIN arr2 AS y) WHERE explain LIKE '% Output: %';
SELECT count() FROM (EXPLAIN actions = 1 SELECT l.tup FROM t_sizes AS l ARRAY JOIN arr INNER JOIN t_sizes AS r ON l.id = r.id ORDER BY r.tup.a DESC LIMIT 2) WHERE explain LIKE '%Lazily read columns: tup%' OR explain LIKE '%ARRAY JOIN arr.size0 (only sizes)%';

DROP TABLE t_sizes;
