-- `optimize_rewrite_array_exists_like_to_or` copies the haystack once per pattern, so rewriting every level of nested
-- `LIKE SOME` would grow the query tree exponentially: 8 patterns at 6 levels make about 8^6 copies.
-- The rewrite is skipped where the copies would be too large, and the original expression is executed instead.

SET max_memory_usage = 268435456;

SELECT '-- 6 levels, LIKE';
WITH ['0', '1', '2', '3', '4', '5', '6', '7'] AS p SELECT toString(toString(toString(toString(toString(toString(toString(number) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) FROM numbers(3) SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
WITH ['0', '1', '2', '3', '4', '5', '6', '7'] AS p SELECT toString(toString(toString(toString(toString(toString(toString(number) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) FROM numbers(3) SETTINGS optimize_rewrite_array_exists_like_to_or = 1;
SELECT '-- 6 levels, ILIKE';
WITH ['0', '1', '2', '3', '4', '5', '6', '7'] AS p SELECT toString(toString(toString(toString(toString(toString(toString(number) ILIKE SOME(p)) ILIKE SOME(p)) ILIKE SOME(p)) ILIKE SOME(p)) ILIKE SOME(p)) ILIKE SOME(p)) FROM numbers(3) SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
WITH ['0', '1', '2', '3', '4', '5', '6', '7'] AS p SELECT toString(toString(toString(toString(toString(toString(toString(number) ILIKE SOME(p)) ILIKE SOME(p)) ILIKE SOME(p)) ILIKE SOME(p)) ILIKE SOME(p)) ILIKE SOME(p)) FROM numbers(3) SETTINGS optimize_rewrite_array_exists_like_to_or = 1;
SELECT '-- 6 levels, NOT LIKE';
WITH ['0', '1', '2', '3', '4', '5', '6', '7'] AS p SELECT toString(toString(toString(toString(toString(toString(toString(number) NOT LIKE SOME(p)) NOT LIKE SOME(p)) NOT LIKE SOME(p)) NOT LIKE SOME(p)) NOT LIKE SOME(p)) NOT LIKE SOME(p)) FROM numbers(3) SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
WITH ['0', '1', '2', '3', '4', '5', '6', '7'] AS p SELECT toString(toString(toString(toString(toString(toString(toString(number) NOT LIKE SOME(p)) NOT LIKE SOME(p)) NOT LIKE SOME(p)) NOT LIKE SOME(p)) NOT LIKE SOME(p)) NOT LIKE SOME(p)) FROM numbers(3) SETTINGS optimize_rewrite_array_exists_like_to_or = 1;
SELECT '-- 6 levels, NOT ILIKE';
WITH ['0', '1', '2', '3', '4', '5', '6', '7'] AS p SELECT toString(toString(toString(toString(toString(toString(toString(number) NOT ILIKE SOME(p)) NOT ILIKE SOME(p)) NOT ILIKE SOME(p)) NOT ILIKE SOME(p)) NOT ILIKE SOME(p)) NOT ILIKE SOME(p)) FROM numbers(3) SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
WITH ['0', '1', '2', '3', '4', '5', '6', '7'] AS p SELECT toString(toString(toString(toString(toString(toString(toString(number) NOT ILIKE SOME(p)) NOT ILIKE SOME(p)) NOT ILIKE SOME(p)) NOT ILIKE SOME(p)) NOT ILIKE SOME(p)) NOT ILIKE SOME(p)) FROM numbers(3) SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- the inner levels are rewritten, the outer ones are not';
SELECT countSubstrings(explain, 'arrayExists(lambda') > 0, countSubstrings(explain, 'or(like(') > 0, length(explain) < 100000
FROM
(
    EXPLAIN SYNTAX run_query_tree_passes = 1, oneline = 1 WITH ['0', '1', '2', '3', '4', '5', '6', '7'] AS p SELECT toString(toString(toString(toString(toString(toString(toString(number) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) AS x FROM numbers(3) SETTINGS optimize_rewrite_array_exists_like_to_or = 1
);

SELECT '-- a grouping key gets the same decision in SELECT and GROUP BY';
WITH ['0', '1', '2', '3', '4', '5', '6', '7'] AS p SELECT toString(toString(toString(toString(toString(toString(number) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p) AS k, count() FROM numbers(3) GROUP BY ROLLUP(k) ORDER BY k NULLS LAST, count() SETTINGS optimize_rewrite_array_exists_like_to_or = 0, group_by_use_nulls = 0;
WITH ['0', '1', '2', '3', '4', '5', '6', '7'] AS p SELECT toString(toString(toString(toString(toString(toString(number) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p) AS k, count() FROM numbers(3) GROUP BY ROLLUP(k) ORDER BY k NULLS LAST, count() SETTINGS optimize_rewrite_array_exists_like_to_or = 1, group_by_use_nulls = 0;
WITH ['0', '1', '2', '3', '4', '5', '6', '7'] AS p SELECT toString(toString(toString(toString(toString(toString(number) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p) AS k, count() FROM numbers(3) GROUP BY ROLLUP(k) ORDER BY k NULLS LAST, count() SETTINGS optimize_rewrite_array_exists_like_to_or = 0, group_by_use_nulls = 1;
WITH ['0', '1', '2', '3', '4', '5', '6', '7'] AS p SELECT toString(toString(toString(toString(toString(toString(number) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p)) LIKE SOME(p) AS k, count() FROM numbers(3) GROUP BY ROLLUP(k) ORDER BY k NULLS LAST, count() SETTINGS optimize_rewrite_array_exists_like_to_or = 1, group_by_use_nulls = 1;

SELECT '-- the limit for a flat list: 1000 patterns are rewritten, 1001 are not';
SELECT countSubstrings(explain, 'arrayExists(lambda') FROM (EXPLAIN SYNTAX run_query_tree_passes = 1, oneline = 1 SELECT count() FROM (SELECT toString(number) AS s FROM numbers(100)) WHERE s LIKE SOME(arrayPushBack(arrayWithConstant(999, 'q'), '%x')) SETTINGS optimize_rewrite_array_exists_like_to_or = 1);
SELECT countSubstrings(explain, 'arrayExists(lambda') FROM (EXPLAIN SYNTAX run_query_tree_passes = 1, oneline = 1 SELECT count() FROM (SELECT toString(number) AS s FROM numbers(100)) WHERE s LIKE SOME(arrayPushBack(arrayWithConstant(1000, 'q'), '%x')) SETTINGS optimize_rewrite_array_exists_like_to_or = 1);

SELECT '-- a long list of patterns';
SELECT count() FROM numbers(100) WHERE toString(number) LIKE SOME(arrayPushBack(arrayWithConstant(999, 'q'), '%5')) SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT count() FROM numbers(100) WHERE toString(number) LIKE SOME(arrayPushBack(arrayWithConstant(999, 'q'), '%5')) SETTINGS optimize_rewrite_array_exists_like_to_or = 1;
SELECT count() FROM numbers(100) WHERE toString(number) LIKE SOME(arrayPushBack(arrayWithConstant(5000, 'q'), '%5')) SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT count() FROM numbers(100) WHERE toString(number) LIKE SOME(arrayPushBack(arrayWithConstant(5000, 'q'), '%5')) SETTINGS optimize_rewrite_array_exists_like_to_or = 1;
