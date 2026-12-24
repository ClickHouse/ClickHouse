-- A header can have two columns of one name. A filter on the second column must not read the first one.
-- Each side of `UNION DISTINCT` returns the columns `[k, k]` with the values `number` and `number + 10`.

SET prefer_column_name_to_alias = 1;
SET query_plan_filter_push_down = 1, query_plan_merge_filters = 1;

SELECT 'the filter goes below Distinct';

SELECT * FROM
(
    SELECT 100 AS p, 200 AS q
    UNION ALL
    (
        SELECT k, k2 AS k FROM (SELECT number AS k, number + 10 AS k2 FROM numbers(3))
        UNION DISTINCT
        SELECT k, k2 AS k FROM (SELECT number AS k, number + 10 AS k2 FROM numbers(3))
    )
)
WHERE q = 11 ORDER BY p;

SELECT * FROM
(
    SELECT 100 AS p, 200 AS q
    UNION ALL
    (
        SELECT k, k2 AS k FROM (SELECT number AS k, number + 10 AS k2 FROM numbers(3))
        UNION DISTINCT
        SELECT k, k2 AS k FROM (SELECT number AS k, number + 10 AS k2 FROM numbers(3))
    )
)
WHERE q = 11 ORDER BY p
SETTINGS query_plan_enable_optimizations = 0;

SELECT 'the filter stays above Distinct and runs each atom of the AND chain as its own filter';

SELECT * FROM
(
    SELECT 100 AS p, 200 AS q
    UNION ALL
    (
        SELECT k, k2 AS k FROM (SELECT number AS k, number + 10 AS k2 FROM numbers(3))
        UNION DISTINCT
        SELECT k, k2 AS k FROM (SELECT number AS k, number + 10 AS k2 FROM numbers(3))
    )
)
WHERE q + rand() % 1 = 11 AND q + rand() % 1 < 12 ORDER BY p;

SELECT * FROM
(
    SELECT 100 AS p, 200 AS q
    UNION ALL
    (
        SELECT k, k2 AS k FROM (SELECT number AS k, number + 10 AS k2 FROM numbers(3))
        UNION DISTINCT
        SELECT k, k2 AS k FROM (SELECT number AS k, number + 10 AS k2 FROM numbers(3))
    )
)
WHERE q + rand() % 1 = 11 AND q + rand() % 1 < 12 ORDER BY p
SETTINGS query_plan_enable_optimizations = 0;
