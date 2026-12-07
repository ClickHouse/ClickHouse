-- The passes below keep expressions in hash tables and compare them with the comparison of the column sources by identity.
-- `l.x` and `r.x` are columns of two subqueries with the same content, and they are different expressions.

SET enable_analyzer = 1;

SELECT '-- optimize_or_like_chain';

SET optimize_or_like_chain = 1;
SET optimize_or_like_chain_min_substrings = 2;

SELECT l.s, r.s
FROM (SELECT toString(number) AS s FROM numbers(3)) AS l, (SELECT toString(number) AS s FROM numbers(3)) AS r
WHERE l.s LIKE '%0%' OR r.s LIKE '%1%' OR l.s LIKE '%2%' OR r.s LIKE '%2%'
ORDER BY ALL;

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.s, r.s
FROM (SELECT toString(number) AS s FROM numbers(3)) AS l, (SELECT toString(number) AS s FROM numbers(3)) AS r
WHERE l.s LIKE '%0%' OR r.s LIKE '%1%' OR l.s LIKE '%2%' OR r.s LIKE '%2%';

SELECT '-- optimize_syntax_fuse_functions';

SET optimize_syntax_fuse_functions = 1;
SET optimize_normalize_count_variants = 1;

SELECT sum(l.x), count(l.x), avg(r.x), sum(r.x), avg(l.x)
FROM (SELECT number AS x FROM numbers(4)) AS l, (SELECT number AS x FROM numbers(4)) AS r
WHERE r.x < 2;

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT sum(l.x), count(l.x), avg(r.x), sum(r.x), avg(l.x)
FROM (SELECT number AS x FROM numbers(4)) AS l, (SELECT number AS x FROM numbers(4)) AS r
WHERE r.x < 2;

SELECT '-- optimize_truncate_order_by_after_group_by_keys';

SET optimize_truncate_order_by_after_group_by_keys = 1;

SELECT l.x, r.x, count()
FROM (SELECT number % 2 AS x FROM numbers(4)) AS l, (SELECT number % 2 AS x FROM numbers(4)) AS r
GROUP BY l.x, r.x
ORDER BY l.x, count(), r.x, sum(l.x);

-- The two keys are covered after `r.x`, and not after `l.x`.
EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.x, r.x, count()
FROM (SELECT number % 2 AS x FROM numbers(4)) AS l, (SELECT number % 2 AS x FROM numbers(4)) AS r
GROUP BY l.x, r.x
ORDER BY l.x, count(), r.x, sum(l.x);

SELECT '-- optimize_uniq_to_count';

SET optimize_uniq_to_count = 1;

SELECT uniqExact(x, y) FROM (SELECT DISTINCT number % 2 AS x, number % 3 AS y FROM numbers(12));
SELECT uniqExact(x, x) FROM (SELECT DISTINCT number % 2 AS x, number % 3 AS y FROM numbers(12));

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT uniqExact(x, y) FROM (SELECT DISTINCT number % 2 AS x, number % 3 AS y FROM numbers(12));

-- The arguments are the same column twice, and not the two columns of the subquery.
EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT uniqExact(x, x) FROM (SELECT DISTINCT number % 2 AS x, number % 3 AS y FROM numbers(12));

SELECT '-- Folding of `if` with a constant condition in the keys of GROUPING SETS';

-- `if(1, r.x, l.x)` is folded to `r.x`, which is not the key `l.x` of the other grouping set.
SELECT l.x, if(1, r.x, l.x) AS k, count()
FROM (SELECT number % 2 AS x FROM numbers(4)) AS l, (SELECT number % 2 AS x FROM numbers(4)) AS r
GROUP BY GROUPING SETS ((l.x), (k))
ORDER BY ALL;

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.x, if(1, r.x, l.x) AS k, count()
FROM (SELECT number % 2 AS x FROM numbers(4)) AS l, (SELECT number % 2 AS x FROM numbers(4)) AS r
GROUP BY GROUPING SETS ((l.x), (k));

-- Folding `if(1, l.x, r.x)` to `l.x` would make the keys of the two grouping sets equal, so it is not done.
SELECT l.x, if(1, l.x, r.x) AS k, count()
FROM (SELECT number % 2 AS x FROM numbers(4)) AS l, (SELECT number % 2 AS x FROM numbers(4)) AS r
GROUP BY GROUPING SETS ((l.x), (k))
ORDER BY ALL;

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.x, if(1, l.x, r.x) AS k, count()
FROM (SELECT number % 2 AS x FROM numbers(4)) AS l, (SELECT number % 2 AS x FROM numbers(4)) AS r
GROUP BY GROUPING SETS ((l.x), (k));
