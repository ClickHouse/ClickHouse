-- https://github.com/ClickHouse/ClickHouse/issues/80495
SELECT DISTINCT
    1 AS a,
    arrayMap(x -> intDiv(x, a), [1, 2, 3])
GROUP BY
    *,
    2,
    2,
    *,
    isNullable(2) IS NOT NULL
WITH CUBE
ORDER BY ALL DESC
SETTINGS max_threads = 1, group_by_use_nulls = true;