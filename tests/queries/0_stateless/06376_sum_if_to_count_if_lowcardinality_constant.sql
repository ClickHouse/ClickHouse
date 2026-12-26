-- `optimize_rewrite_sum_if_to_count_if` is declared in src/Core/Settings.cpp as
-- "Rewrite sumIf() and sum(if()) function countIf() function when logically equivalent".
-- The rewrite is therefore an optimization: whether it fires or not, the aggregate must
-- return the same value.
--
-- SumIfToCountIfPass only rewrites when the summed constant has a native integer type.
-- `toLowCardinality(7)` folds to a constant of type LowCardinality(UInt8), which is not a
-- native integer, so the pass leaves `sumIf` / `sum(if(...))` in place. This test pins the
-- setting on both sides and asserts that the value is the same in either case.

SET aggregate_functions_null_for_empty = 0;
-- Isolate this pass: `optimize_rewrite_aggregate_function_with_if` reaches the same rewrite by
-- turning `sum(if(cond, x, 0))` into `sumIf(x, cond)` first.
SET optimize_rewrite_aggregate_function_with_if = 0;

-- numbers(10) has 4 rows with `number % 3 = 0` (0, 3, 6, 9) and 6 rows without, so every
-- `sum` of the constant 7 over the matching rows must be 7 * 4 = 28.

SET optimize_rewrite_sum_if_to_count_if = 1;

SELECT 'rewrite enabled';
SELECT 'countIf', countIf(number % 3 = 0) FROM numbers(10);
-- Native integer constant: the pass rewrites this into `7 * countIf(number % 3 = 0)`.
SELECT 'sumIf native', sumIf(7, number % 3 = 0) FROM numbers(10);
-- LowCardinality constant: the pass keeps `sumIf`, the value must not change.
SELECT 'sumIf lowcardinality', sumIf(toLowCardinality(7), number % 3 = 0) FROM numbers(10);
-- Native integer constants: the pass rewrites this into `7 * countIf(number % 3 = 0)`.
SELECT 'sum if native', sum(if(number % 3 = 0, 7, 0)) FROM numbers(10);
-- LowCardinality constant in the `then` branch: the pass keeps `sum(if(...))`.
SELECT 'sum if then lowcardinality', sum(if(number % 3 = 0, toLowCardinality(7), 0)) FROM numbers(10);
-- LowCardinality constant in the `else` branch: the pass keeps `sum(if(...))`.
SELECT 'sum if else lowcardinality', sum(if(number % 3 = 0, 7, toLowCardinality(0))) FROM numbers(10);
-- The pass only looks at an aggregate whose result type is UInt64; a LowCardinality argument
-- does not change the result type of `sum`.
SELECT 'types',
    toTypeName(sumIf(toLowCardinality(7), number % 3 = 0)),
    toTypeName(sum(if(number % 3 = 0, toLowCardinality(7), 0))),
    toTypeName(sum(if(number % 3 = 0, 7, toLowCardinality(0))))
FROM numbers(10);

SET optimize_rewrite_sum_if_to_count_if = 0;

SELECT 'rewrite disabled';
SELECT 'countIf', countIf(number % 3 = 0) FROM numbers(10);
SELECT 'sumIf native', sumIf(7, number % 3 = 0) FROM numbers(10);
SELECT 'sumIf lowcardinality', sumIf(toLowCardinality(7), number % 3 = 0) FROM numbers(10);
SELECT 'sum if native', sum(if(number % 3 = 0, 7, 0)) FROM numbers(10);
SELECT 'sum if then lowcardinality', sum(if(number % 3 = 0, toLowCardinality(7), 0)) FROM numbers(10);
SELECT 'sum if else lowcardinality', sum(if(number % 3 = 0, 7, toLowCardinality(0))) FROM numbers(10);
