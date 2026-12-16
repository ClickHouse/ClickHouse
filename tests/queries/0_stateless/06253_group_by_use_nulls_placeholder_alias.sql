-- A scalar alias named like a placeholder keeps its expression semantics with `group_by_use_nulls`:
-- it must not be resolved against the original type of the grouping key before the key becomes `Nullable`.

SET enable_analyzer = 1;

WITH getSubcolumn(number, 'null') AS _1
SELECT arrayPartialSort(_1, [3, 1, 2])
FROM numbers(1)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

WITH getSubcolumn(number, 'null') AS _1
SELECT arrayPartialSort(_1, [3, 1, 2]), * APPLY toString
FROM numbers(1)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- Without the alias, the placeholder is still lifted to a lambda.
SELECT arrayMap(_1 + 1, [number]), * APPLY toString
FROM numbers(1)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
