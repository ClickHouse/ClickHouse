-- `NOT LIKE SOME` and `NOT ILIKE SOME` are true if at least one pattern does not match, so
-- `optimize_rewrite_array_exists_like_to_or` rewrites them to an `OR` chain too, not to `AND`.
-- Every query runs with the rewrite disabled and enabled, and both must return the same result.

DROP TABLE IF EXISTS t_not_like_some;

CREATE TABLE t_not_like_some (n UInt8, s String, lcs LowCardinality(String), ns Nullable(String)) ENGINE = MergeTree ORDER BY n;

INSERT INTO t_not_like_some
SELECT number + 1 AS n, arrayElement(['abc', 'ABC', 'az', 'z', '', 'a%'], n) AS s, s, if(n = 3, NULL, s) FROM numbers(6);

SELECT '-- rewritten to OR';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT count() FROM t_not_like_some WHERE s NOT LIKE SOME(['%a%', '%z%']) SETTINGS optimize_rewrite_array_exists_like_to_or = 1;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT count() FROM t_not_like_some WHERE s NOT ILIKE SOME(['%a%', '%z%']) SETTINGS optimize_rewrite_array_exists_like_to_or = 1;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT count() FROM t_not_like_some WHERE s NOT LIKE SOME(['%a%']) SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- not rewritten: a Nullable haystack, a NULL pattern, a trailing escape, ALL';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT count() FROM t_not_like_some WHERE ns NOT LIKE SOME(['%a%', '%z%']) SETTINGS optimize_rewrite_array_exists_like_to_or = 1;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT count() FROM t_not_like_some WHERE s NOT LIKE SOME(['%a%', NULL]) SETTINGS optimize_rewrite_array_exists_like_to_or = 1;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT count() FROM t_not_like_some WHERE s NOT LIKE SOME(['%a%', 'a\\']) SETTINGS optimize_rewrite_array_exists_like_to_or = 1;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT count() FROM t_not_like_some WHERE s NOT LIKE ALL(['%a%', '%z%']) SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- SOME is OR: 1 where one pattern does not match, 0 only for az';
SELECT s, s NOT LIKE SOME(['%a%', '%z%']) FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT s, s NOT LIKE SOME(['%a%', '%z%']) FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- case-insensitive';
SELECT s, s NOT ILIKE SOME(['%a%', '%b%']) FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT s, s NOT ILIKE SOME(['%a%', '%b%']) FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- single pattern';
SELECT s, s NOT LIKE SOME(['%a%']) FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT s, s NOT LIKE SOME(['%a%']) FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- escaped wildcard, prefix and suffix';
SELECT s, s NOT LIKE SOME(['a\\%', 'a%', '%']) FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT s, s NOT LIKE SOME(['a\\%', 'a%', '%']) FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- differs from NOT (LIKE SOME)';
SELECT s, s NOT LIKE SOME(['%a%', '%z%']) AS not_like_some, NOT (s LIKE SOME(['%a%', '%z%'])) AS negated FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT s, s NOT LIKE SOME(['%a%', '%z%']) AS not_like_some, NOT (s LIKE SOME(['%a%', '%z%'])) AS negated FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- LowCardinality';
SELECT s, lcs NOT LIKE SOME(['%a%', '%z%']) FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT s, lcs NOT LIKE SOME(['%a%', '%z%']) FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- Nullable';
SELECT ns, ns NOT LIKE SOME(['%a%', '%z%']) FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT ns, ns NOT LIKE SOME(['%a%', '%z%']) FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- NULL pattern';
SELECT s, s NOT LIKE SOME(['%a%', NULL]) FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT s, s NOT LIKE SOME(['%a%', NULL]) FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- ALL';
SELECT s, s NOT LIKE ALL(['%a%', '%z%']) FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT s, s NOT LIKE ALL(['%a%', '%z%']) FROM t_not_like_some ORDER BY n SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- WHERE';
SELECT count() FROM t_not_like_some WHERE s NOT ILIKE SOME(['%a%', '%z%']) SETTINGS optimize_rewrite_array_exists_like_to_or = 0;
SELECT count() FROM t_not_like_some WHERE s NOT ILIKE SOME(['%a%', '%z%']) SETTINGS optimize_rewrite_array_exists_like_to_or = 1;

SELECT '-- grouping key with group_by_use_nulls';
SELECT s NOT LIKE SOME(['%a%', '%z%']) AS k, count() FROM t_not_like_some GROUP BY ROLLUP(k) ORDER BY k NULLS LAST SETTINGS optimize_rewrite_array_exists_like_to_or = 0, group_by_use_nulls = 1;
SELECT s NOT LIKE SOME(['%a%', '%z%']) AS k, count() FROM t_not_like_some GROUP BY ROLLUP(k) ORDER BY k NULLS LAST SETTINGS optimize_rewrite_array_exists_like_to_or = 1, group_by_use_nulls = 1;

SELECT '-- a malformed pattern throws in both cases';
SELECT count() FROM t_not_like_some WHERE s NOT LIKE SOME(['x', 'a\\']) SETTINGS optimize_rewrite_array_exists_like_to_or = 0, short_circuit_function_evaluation = 'force_enable'; -- { serverError CANNOT_PARSE_ESCAPE_SEQUENCE }
SELECT count() FROM t_not_like_some WHERE s NOT LIKE SOME(['x', 'a\\']) SETTINGS optimize_rewrite_array_exists_like_to_or = 1, short_circuit_function_evaluation = 'force_enable'; -- { serverError CANNOT_PARSE_ESCAPE_SEQUENCE }

DROP TABLE t_not_like_some;
