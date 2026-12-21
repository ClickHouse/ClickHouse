-- The passes that remove the functions of other keys from `GROUP BY` and `LIMIT BY` compare the keys
-- with the comparison of the column sources by identity.
-- `l.x` and `r.x` are columns of two subqueries with the same content: a function of `l.x` is removed
-- if `l.x` is a key, and a function of `r.x` is not.

SET enable_analyzer = 1;
SET optimize_group_by_function_keys = 1;
SET optimize_limit_by_function_keys = 1;
SET optimize_injective_functions_in_group_by = 1;
SET optimize_injective_functions_in_limit_by = 1;

SELECT 'GROUP BY';

SELECT count()
FROM (SELECT number AS x FROM numbers(4)) AS l JOIN (SELECT number AS x FROM numbers(4)) AS r ON l.x + 1 = r.x
GROUP BY l.x, l.x + 1, r.x + 1
ORDER BY ALL;

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT count()
FROM (SELECT number AS x FROM numbers(4)) AS l JOIN (SELECT number AS x FROM numbers(4)) AS r ON l.x + 1 = r.x
GROUP BY l.x, l.x + 1, r.x + 1;

SELECT 'LIMIT BY';

SELECT l.x
FROM (SELECT number AS x FROM numbers(4)) AS l JOIN (SELECT number AS x FROM numbers(4)) AS r ON l.x + 1 = r.x
ORDER BY l.x
LIMIT 1 BY l.x, l.x + 1, r.x + 1;

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.x
FROM (SELECT number AS x FROM numbers(4)) AS l JOIN (SELECT number AS x FROM numbers(4)) AS r ON l.x + 1 = r.x
LIMIT 1 BY l.x, l.x + 1, r.x + 1;

SELECT 'LIMIT BY with injective functions of GROUP BY keys';

-- `toString(l.x)` is a `GROUP BY` key, and it stays in `LIMIT BY`. `toString(r.x)` is not, and it is replaced with `r.x`.
EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT toString(l.x)
FROM (SELECT number AS x FROM numbers(4)) AS l JOIN (SELECT number AS x FROM numbers(4)) AS r ON l.x + 1 = r.x
GROUP BY toString(l.x), r.x
LIMIT 1 BY toString(l.x), toString(r.x)
SETTINGS optimize_injective_functions_in_group_by = 0;
