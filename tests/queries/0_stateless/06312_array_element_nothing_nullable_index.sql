-- A `Nullable` index into `Array(Nothing)` returns NULL, the only value of `Nullable(Nothing)`.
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
-- Repro 2 of the issue: the distributed plan ships the constant, to in-process tasks and to the workers.
SELECT if(arraySort(x -> x, [])[toNullable(1)], throwIf(1), 2)
SETTINGS short_circuit_function_evaluation = 'enable', make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, distributed_plan_execute_locally = 1;
SELECT if(arraySort(x -> x, [])[toNullable(1)], throwIf(1), 2)
SETTINGS short_circuit_function_evaluation = 'enable', make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, distributed_plan_execute_locally = 0;
