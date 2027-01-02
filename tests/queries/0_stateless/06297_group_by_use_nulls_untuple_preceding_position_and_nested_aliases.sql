-- With `group_by_use_nulls`, a positional argument of GROUP BY after an `untuple` item does not resolve that item
-- before the Nullable keys are known, if the number of its columns is known without that.
SELECT untuple(tuple(getSubcolumn(c, 'null'))), c
FROM (SELECT number AS c FROM numbers(3))
GROUP BY 2 WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT untuple(tuple(getSubcolumn(c, 'null'), 5)), c
FROM (SELECT number AS c FROM numbers(3))
GROUP BY 3 WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT untuple(tuple(getSubcolumn(c, 'null'))), c
FROM (SELECT number AS c FROM numbers(3))
GROUP BY GROUPING SETS ((2), ())
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- A referenced column of an `untuple` item is still resolved.
SELECT untuple(tuple(toString(c), 5)), c
FROM (SELECT number AS c FROM numbers(3))
GROUP BY 3, 2 WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- Nested constant aliases in a condition of a transformer are bound once per alias.
WITH
    1 AS a0,
    greatest(a0, a0, a0, a0) AS a1,
    greatest(a1, a1, a1, a1) AS a2,
    greatest(a2, a2, a2, a2) AS a3,
    greatest(a3, a3, a3, a3) AS a4,
    greatest(a4, a4, a4, a4) AS a5,
    greatest(a5, a5, a5, a5) AS a6,
    greatest(a6, a6, a6, a6) AS a7,
    greatest(a7, a7, a7, a7) AS a8
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> if(a8 > 0, 0, x)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
SETTINGS group_by_use_nulls = 1, max_memory_usage = 100000000;
