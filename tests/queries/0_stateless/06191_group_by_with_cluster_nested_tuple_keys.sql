-- The cluster key position must account for nested tuples that `group_by_unwrap_nested_tuples` flattens.
SET allow_experimental_group_by_with_cluster = 1;
SET group_by_unwrap_nested_tuples = 1;

SELECT a, b, c, min(x), max(x), count()
FROM (SELECT 0 AS a, 0 AS b, number % 2 AS c, number AS x FROM numbers(12))
GROUP BY ((a, b), c), x WITH CLUSTER 2
ORDER BY c;
