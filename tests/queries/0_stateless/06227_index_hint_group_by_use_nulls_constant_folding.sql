-- https://github.com/ClickHouse/ClickHouse/issues/142728
-- With `group_by_use_nulls` the key of a `ROLLUP` has a `Nullable` type, and `indexHint` folds the key expression again.
-- The fold must run the function with its own result type, not with the `Nullable` one.

SET enable_analyzer = 1;

SELECT toDateTime(arrayExists(x -> x > 0, [1]), 'UTC') + 1 AS b, indexHint(b) GROUP BY b WITH ROLLUP ORDER BY b SETTINGS group_by_use_nulls = 1;
SELECT toDate(arrayExists(x -> x > 0, [1])) + 1 AS b, indexHint(b) GROUP BY b WITH ROLLUP ORDER BY b SETTINGS group_by_use_nulls = 1;
