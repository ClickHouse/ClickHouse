-- https://github.com/ClickHouse/ClickHouse/issues/83433
-- `GROUP BY ALL` used to add the SELECT tuple as a single grouping key without unwrapping it into
-- its elements, unlike an explicit `GROUP BY tuple(...)`. Combined with `OrderByTupleEliminationPass`
-- (which rewrites `ORDER BY tuple(a, b)` into `ORDER BY a, b`), this referenced columns missing from
-- the aggregated block and threw NOT_FOUND_COLUMN_IN_BLOCK.

SELECT ((v0.c0, v0.c1)) FROM (SELECT 1 c0, 2 c1) v0 GROUP BY ALL ORDER BY ALL
    SETTINGS optimize_injective_functions_in_group_by = 0;

SELECT ((v0.c0, v0.c1)) FROM (SELECT 1 c0, 2 c1) v0 GROUP BY ALL ORDER BY ALL
    SETTINGS optimize_injective_functions_in_group_by = 1;

-- `GROUP BY ALL` with an explicit `ORDER BY` of the same tuple.
SELECT tuple(c0, c1) AS t FROM (SELECT 1 c0, 2 c1) v0 GROUP BY ALL ORDER BY t
    SETTINGS optimize_injective_functions_in_group_by = 0;

-- Multiple rows, to check the grouping is still correct after unwrapping the tuple key.
SELECT (c0, c1) FROM (SELECT number % 3 AS c0, number % 2 AS c1 FROM numbers(10)) GROUP BY ALL ORDER BY ALL
    SETTINGS optimize_injective_functions_in_group_by = 0;

-- Nested tuple: every tuple level is unwrapped, mirroring explicit `GROUP BY`.
SELECT (c0, (c0, c1)) FROM (SELECT 1 c0, 2 c1) v0 GROUP BY ALL ORDER BY ALL
    SETTINGS optimize_injective_functions_in_group_by = 0;

-- Tuple mixing a plain column with an aggregate: the aggregate is not part of the grouping key.
SELECT (c0, sum(c1)) FROM (SELECT number % 3 AS c0, number AS c1 FROM numbers(10)) GROUP BY ALL ORDER BY ALL
    SETTINGS optimize_injective_functions_in_group_by = 0;

-- Nested tuple with ROLLUP: the inner tuple stays one key, so `(c0, c1)` and `c2` roll up.
SELECT ((c0, c1), c2), count() FROM (SELECT number % 2 AS c0, number % 3 AS c1, number % 4 AS c2 FROM numbers(12)) GROUP BY ALL WITH ROLLUP ORDER BY ALL
    SETTINGS optimize_injective_functions_in_group_by = 0;

-- Nested tuple with TOTALS: every level is unwrapped, so the totals row keeps the constant `'x'`, as with explicit `GROUP BY`.
SELECT ((c0, 'x'), c1), count() FROM (SELECT number % 2 AS c0, number % 3 AS c1 FROM numbers(4)) GROUP BY ALL WITH TOTALS ORDER BY ALL
    SETTINGS optimize_injective_functions_in_group_by = 0;

-- `group_by_unwrap_nested_tuples = 0` keeps `(c0, 'x')` as one key, as before 26.12.
SELECT ((c0, 'x'), c1), count() FROM (SELECT number % 2 AS c0, number % 3 AS c1 FROM numbers(4)) GROUP BY ALL WITH TOTALS ORDER BY ALL
    SETTINGS optimize_injective_functions_in_group_by = 0, group_by_unwrap_nested_tuples = 0;
