-- Every row of `Nullable(Nothing)` is NULL, because `Nothing` has no values.
-- https://github.com/ClickHouse/ClickHouse/issues/141489
SELECT [][toNullable(1)], [][toNullable(0)], [][CAST(NULL, 'Nullable(UInt8)')], toTypeName([][toNullable(1)]);
SELECT arraySort(x -> x, [])[toNullable(1)], arrayFilter(x -> 1, [])[toNullable(-1)];
SELECT materialize([])[toNullable(number)] FROM numbers(2);
SELECT materialize([])[materialize(toNullable(0))];
SELECT materialize([])[toNullable(0)]; -- { serverError ZERO_ARRAY_OR_TUPLE_INDEX }
SELECT CAST(map(), 'Map(String, Nothing)')[toNullable(1)]; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT a[toNullable(y)] FROM (SELECT materialize([]) AS a) ARRAY JOIN [1, 2] AS y SETTINGS enable_lazy_columns_replication = 1;
SELECT a[i] FROM (SELECT materialize([]) AS a, toNullable(materialize(1)) AS i) ARRAY JOIN [1, 2] AS y SETTINGS enable_lazy_columns_replication = 1;
SELECT CAST(map(), 'Map(String, Nothing)')[toNullable('a')];
SELECT arrayElementOrNull([], 1), [][[toNullable(1), 2]], arrayElementOrNull([], [1]);
SELECT arrayResize(materialize([]), number + 1)[toNullable(1)], arrayResize(materialize([]), number + 1)[[toNullable(1), toNullable(3)]] FROM numbers(2);
SELECT toNullable(materialize([])[1]);
SELECT toNullable([][1]);
SELECT CAST(materialize([])[1], 'Nullable(Nothing)');
SELECT if(number = 0, materialize([])[1], NULL) FROM numbers(1);
SELECT multiIf(number = 0, materialize([])[1], NULL) FROM numbers(1);
SELECT [NULL, materialize([])[1]];
SELECT tuple(toNullable(materialize([])[1]));
SELECT arrayMap(x -> toNullable(x), arrayResize(materialize([]), 1));
SELECT CAST(arrayResize(materialize([]), 1), 'Array(Nullable(Nothing))');
SELECT tupleToNameValuePairs(toNullable(tuple([][1])));
SELECT tupleToNameValuePairs(toNullable(tuple(materialize([])[1]))) FROM numbers(2);
-- A NULL is a member of a set of `Nullable(Nothing)`, and no value is.
SELECT x IN (SELECT NULL), x NOT IN (SELECT NULL), materialize(toNullable(1)) IN (SELECT NULL)
FROM (SELECT materialize(CAST(NULL, 'Nullable(UInt8)')) AS x) SETTINGS transform_null_in = 1;
SELECT groupArray((x, y) IN (SELECT NULL, NULL)), groupArray(x IS NULL AND y IS NULL)
FROM (SELECT if(number % 2, NULL, number) AS x, if(number % 3, NULL, number) AS y FROM numbers(12))
SETTINGS transform_null_in = 1;
-- `Native` data written before every row of `Nullable(Nothing)` was NULL: an all-zero null map, and a mixed one.
SELECT n, isNull(n), n IN (SELECT NULL), n NOT IN (SELECT NULL)
FROM format(Native, unhex('0101016e114e756c6c61626c65284e6f7468696e67290030'))
SETTINGS transform_null_in = 1;
SELECT n, isNull(n), n IN (SELECT NULL), n NOT IN (SELECT NULL)
FROM format(Native, unhex('0102016e114e756c6c61626c65284e6f7468696e672900013030'))
SETTINGS transform_null_in = 1;
-- A `groupArray` state written by master from the mixed null map above.
SELECT s, arrayMap(t -> t.1 IN (SELECT NULL), s)
FROM (SELECT finalizeAggregation(materialize(CAST(unhex('020200000101'), 'AggregateFunction(groupArray, Tuple(Nullable(Nothing)))'))) AS s)
SETTINGS transform_null_in = 1;
-- A NULL flag other than 1 (here 2, from `if`) read back from an aggregate state is still the same `GROUP BY` key.
WITH src AS (SELECT tuple(if(number % 3, NULL, number)) AS x FROM numbers(2, 1))
SELECT x, count() FROM (SELECT x FROM src UNION ALL SELECT arrayJoin(groupArray(x)) AS y FROM src) GROUP BY x;
DROP TABLE IF EXISTS t_nullable_nothing;
CREATE TABLE t_nullable_nothing (a UInt64, x Tuple(Nullable(Nothing))) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_nullable_nothing SELECT number, tuple(toNullable(materialize([])[1])) FROM numbers(3);
SELECT a, x, x.1, x.1 IN (SELECT NULL) FROM t_nullable_nothing ORDER BY a SETTINGS transform_null_in = 1;
SELECT a, x.1 FROM t_nullable_nothing ORDER BY a;
DROP TABLE t_nullable_nothing;
-- Repro 2 of the issue: the distributed plan ships the constant, to in-process tasks and to the workers.
SELECT if(arraySort(x -> x, [])[toNullable(1)], throwIf(1), 2)
SETTINGS short_circuit_function_evaluation = 'enable', make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, distributed_plan_execute_locally = 1;
SELECT if(arraySort(x -> x, [])[toNullable(1)], throwIf(1), 2)
SETTINGS short_circuit_function_evaluation = 'enable', make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, distributed_plan_execute_locally = 0;
