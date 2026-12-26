-- A function that the Trino dialect replaces with a whole new expression must be replaced
-- in the `JOIN ... ON` condition as well, not only in the list of children.

SET enable_trino_dialect = 1;
SET dialect = 'trino';

SELECT a.x FROM (SELECT 1 AS x) a JOIN (SELECT 1 AS y) b ON any_match(ARRAY[1], v -> v = 1);
SELECT a.x FROM (SELECT 1 AS x) a JOIN (SELECT 1 AS y) b ON none_match(ARRAY[a.x], v -> v = 2);
