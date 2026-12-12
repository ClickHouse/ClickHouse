-- The duplicates in `ORDER BY` and `LIMIT BY` are found with the comparison of the column sources by identity.
-- `l.x` and `r.x` are columns of two subqueries with the same content, and they are not duplicates.

SET enable_analyzer = 1;

SELECT l.x, r.x
FROM (SELECT number AS x FROM numbers(4)) AS l JOIN (SELECT number AS x FROM numbers(4)) AS r ON l.x + 1 = r.x
ORDER BY l.x DESC, r.x, l.x
LIMIT 1 BY r.x, l.x, r.x;

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.x, r.x
FROM (SELECT number AS x FROM numbers(4)) AS l JOIN (SELECT number AS x FROM numbers(4)) AS r ON l.x + 1 = r.x
ORDER BY l.x DESC, r.x, l.x
LIMIT 1 BY r.x, l.x, r.x;
