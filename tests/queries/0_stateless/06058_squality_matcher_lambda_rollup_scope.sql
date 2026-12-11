SET group_by_use_nulls = 1;

WITH CAST(tuple(arraySum(arrayMap(y -> y + number, [1, 2]))), 'Tuple(z UInt64)') AS q
SELECT q.*, count()
FROM numbers(3)
GROUP BY ROLLUP(getSubcolumn(q, 'z'))
ORDER BY 1 NULLS FIRST;

WITH CAST(tuple(arraySum(arrayMap(y -> y + number, [1, 2]))), 'Tuple(z UInt64)') AS q
SELECT q.* APPLY identity, count()
FROM numbers(3)
GROUP BY ROLLUP(getSubcolumn(q, 'z'))
ORDER BY 1 NULLS FIRST;

WITH CAST(tuple(arraySum(arrayMap(y -> y + number, [1, 2]))), 'Tuple(z UInt64)') AS q
SELECT q.*, count()
FROM numbers(3)
GROUP BY CUBE(getSubcolumn(q, 'z'))
ORDER BY 1 NULLS FIRST;
