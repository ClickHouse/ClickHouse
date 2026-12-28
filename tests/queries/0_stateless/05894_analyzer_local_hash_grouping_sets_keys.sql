-- The keys of a grouping set are deduplicated with the comparison of the column sources by identity.
-- `l.x` and `r.x` are columns of two subqueries with the same content, and they are different keys.

SET enable_analyzer = 1;

SELECT l.x, r.x, grouping(l.x, r.x) AS g, count()
FROM (SELECT number AS x FROM numbers(2)) AS l JOIN (SELECT number AS x FROM numbers(2)) AS r ON l.x + r.x = 1
GROUP BY GROUPING SETS ((l.x, r.x), (l.x, l.x), (r.x))
ORDER BY ALL;

-- The arguments of `__groupingForGroupingSets` show the keys of each grouping set: `[[0, 1], [0], [1]]`.
SELECT explain FROM
(
    EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
    SELECT l.x, r.x, grouping(l.x, r.x) AS g, count()
    FROM (SELECT number AS x FROM numbers(2)) AS l JOIN (SELECT number AS x FROM numbers(2)) AS r ON l.x + r.x = 1
    GROUP BY GROUPING SETS ((l.x, r.x), (l.x, l.x), (r.x))
)
WHERE explain LIKE '%__groupingForGroupingSets%';
