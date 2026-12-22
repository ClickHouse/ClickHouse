-- With `group_by_use_nulls = 1`, the analyzer keeps a `Nullable` copy of a grouping key in the projection
-- next to the key itself, and the planner matches the two by name after aggregation.
-- `optimize_rewrite_array_exists_like_to_or` must rewrite both copies of `LIKE SOME` the same way (or neither),
-- otherwise the projection still needs `number`, which is not available after aggregation.

SET group_by_use_nulls = 1;

SELECT '-- ROLLUP';
SELECT toString(number) LIKE SOME(['0', '1']) AS k, count() FROM numbers(3) GROUP BY ROLLUP(k) ORDER BY k NULLS LAST SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT toString(number) LIKE SOME(['0', '1']) AS k, count() FROM numbers(3) GROUP BY ROLLUP(k) ORDER BY k NULLS LAST SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- both copies are rewritten';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT toString(number) LIKE SOME(['0', '1']) AS k, count() FROM numbers(3) GROUP BY ROLLUP(k) SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- CUBE';
SELECT toString(number) ILIKE SOME(['0', '1']) AS k, count() FROM numbers(3) GROUP BY CUBE(k) ORDER BY k NULLS LAST SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT toString(number) ILIKE SOME(['0', '1']) AS k, count() FROM numbers(3) GROUP BY CUBE(k) ORDER BY k NULLS LAST SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- GROUPING SETS';
SELECT toString(number) LIKE SOME(['0', '1']) AS k, number % 2 AS p, count() FROM numbers(3) GROUP BY GROUPING SETS ((k), (p)) ORDER BY k NULLS LAST, p NULLS LAST SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT toString(number) LIKE SOME(['0', '1']) AS k, number % 2 AS p, count() FROM numbers(3) GROUP BY GROUPING SETS ((k), (p)) ORDER BY k NULLS LAST, p NULLS LAST SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- single pattern';
SELECT toString(number) LIKE SOME(['0']) AS k, count() FROM numbers(3) GROUP BY ROLLUP(k) ORDER BY k NULLS LAST SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT toString(number) LIKE SOME(['0']) AS k, count() FROM numbers(3) GROUP BY ROLLUP(k) ORDER BY k NULLS LAST SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- Nullable haystack: neither copy is rewritten';
SELECT toNullable(toString(number)) LIKE SOME(['0', '1']) AS k, count() FROM numbers(3) GROUP BY ROLLUP(k) ORDER BY k NULLS LAST SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT toNullable(toString(number)) LIKE SOME(['0', '1']) AS k, count() FROM numbers(3) GROUP BY ROLLUP(k) ORDER BY k NULLS LAST SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- NULL haystack: `arrayExists` returns 0, not NULL';
SELECT NULL LIKE SOME(['0', '1']) AS k, count() FROM numbers(3) GROUP BY ROLLUP(k) ORDER BY k NULLS LAST SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT NULL LIKE SOME(['0', '1']) AS k, count() FROM numbers(3) GROUP BY ROLLUP(k) ORDER BY k NULLS LAST SETTINGS optimize_rewrite_array_exists_like_to_or = 1;
