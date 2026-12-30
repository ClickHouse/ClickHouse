-- `optimize_redundant_functions_in_order_by` compares the columns with the comparison of the column sources by identity.
-- `l.x` and `r.x` are columns of two subqueries with the same content: a function of `l.x` after the key `l.x`
-- is removed, and a function of `r.x` is not.

SET enable_analyzer = 1;
SET optimize_redundant_functions_in_order_by = 1;

SELECT l.x, r.x
FROM (SELECT number AS x FROM numbers(4)) AS l JOIN (SELECT number AS x FROM numbers(4)) AS r ON l.x + r.x = 3
ORDER BY intDiv(l.x, 2), negate(r.x), l.x, negate(l.x);

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.x, r.x
FROM (SELECT number AS x FROM numbers(4)) AS l JOIN (SELECT number AS x FROM numbers(4)) AS r ON l.x + r.x = 3
ORDER BY l.x, negate(l.x), negate(r.x), r.x, negate(r.x);
