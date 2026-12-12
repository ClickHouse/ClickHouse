-- `optimize_aggregators_of_group_by_keys` compares the argument of an aggregate function with the `GROUP BY` keys
-- with the comparison of the column sources by identity.
-- `l.y` and `r.y` are columns of two subqueries with the same content: `max(l.y)` is removed, and `max(r.y)` is not.

SET enable_analyzer = 1;
SET optimize_aggregators_of_group_by_keys = 1;

SELECT l.y, max(l.y), max(r.y), max(l.y + 1)
FROM (SELECT number AS x, number % 2 AS y FROM numbers(4)) AS l JOIN (SELECT number AS x, number % 2 AS y FROM numbers(4)) AS r ON l.x + 1 = r.x
GROUP BY l.y
ORDER BY ALL;

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.y, max(l.y), max(r.y), max(l.y + 1)
FROM (SELECT number AS x, number % 2 AS y FROM numbers(4)) AS l JOIN (SELECT number AS x, number % 2 AS y FROM numbers(4)) AS r ON l.x + 1 = r.x
GROUP BY l.y;

SELECT 'grouping sets';

-- Only `l.y` is a key of each grouping set.
EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT max(l.y), max(r.y), max(l.x)
FROM (SELECT number AS x, number % 2 AS y FROM numbers(4)) AS l JOIN (SELECT number AS x, number % 2 AS y FROM numbers(4)) AS r ON l.x + 1 = r.x
GROUP BY GROUPING SETS ((l.y, r.y), (l.y, l.x));
-- Temporary line to make the flaky check run this test.
