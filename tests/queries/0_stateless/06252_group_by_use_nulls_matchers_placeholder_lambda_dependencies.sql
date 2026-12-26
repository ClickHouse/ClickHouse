-- A `REPLACE` transformer in an argument that `resolveFunction` lifts to a lambda is resolved with the rest
-- of the projection, after `GROUP BY`, so it does not make a preceding transformer run before `c` becomes `Nullable`.

SET enable_analyzer = 1;

SELECT COLUMNS('^c$') APPLY (x -> getSubcolumn(x, 'null')),
       arrayMap(tuple(_1, COLUMNS('^c$') REPLACE (1 AS c)), [1])
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY c WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT COLUMNS('^c$') APPLY (x -> getSubcolumn(x, 'null')),
       arrayMap(_1 -> tuple(_1, COLUMNS('^c$') REPLACE (1 AS c)), [1])
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY c WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
