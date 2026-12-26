-- Scoped lambdas must not capture compiler-generated builtin functions created by row-wise `IN` rewrites.

SELECT 'equals';
WITH (a, b) -> 1 AS equals
SELECT (number, 2) IN (rhs) AS matched
FROM
(
    SELECT number, materialize('(1,2)') AS rhs
    FROM numbers(2)
)
ORDER BY number;

SELECT 'equals_limit_by_all';
WITH (a, b) -> 1 AS equals
SELECT (number, 2) IN (rhs) AS matched
FROM
(
    SELECT number, materialize('(1,2)') AS rhs
    FROM numbers(2)
)
ORDER BY number
LIMIT 1 BY ALL;

SELECT 'not_equals';
WITH (a, b) -> 0 AS notEquals
SELECT (number, 2) NOT IN (rhs) AS matched
FROM
(
    SELECT number, materialize('(1,2)') AS rhs
    FROM numbers(2)
)
ORDER BY number;

SELECT 'if_null_is_null_if';
WITH
    (a, b) -> 1 AS equals,
    (a, b) -> 1 AS ifNull,
    x -> 1 AS isNull,
    (c, t, e) -> 1 AS `if`
SELECT (multiIf(number > 1, NULL, number)) IN (rhs) AS matched
FROM
(
    SELECT number, materialize(1) AS rhs
    FROM numbers(3)
)
ORDER BY number;

SELECT 'compare_nulls';
WITH
    (a, b) -> 1 AS isNotDistinctFrom,
    (a, b) -> 1 AS isDistinctFrom
SELECT
    number IN (rhs) AS in_res,
    number NOT IN (rhs) AS not_in_res
FROM
(
    SELECT number, materialize(1) AS rhs
    FROM numbers(2)
)
ORDER BY number
SETTINGS transform_null_in = 1;

SELECT 'cast_override';
WITH
    (x, t) -> 'broken' AS CAST,
    (a, b) -> 1 AS equals
SELECT (number, 2) IN (rhs) AS matched
FROM
(
    SELECT number, materialize('(1,2)') AS rhs
    FROM numbers(2)
)
ORDER BY number;

SELECT 'has_array_not';
WITH
    (a, b) -> 1 AS has,
    (a, b) -> [99] AS array,
    x -> 1 AS not,
    (a, b) -> 1 AS equals
SELECT
    number IN (1, materialize(2)) AS in_res,
    number NOT IN (1, materialize(2)) AS not_in_res
FROM numbers(3)
ORDER BY number;

SELECT 'null_in_tuple_compare_nulls';
WITH
    x -> 0 AS isNull,
    (a, b) -> 0 AS `or`,
    x -> 0 AS not
SELECT
    materialize(CAST(NULL, 'Nullable(Nothing)')) IN (materialize(1), materialize(toNullable(2))) AS in_res,
    materialize(CAST(NULL, 'Nullable(Nothing)')) NOT IN (materialize(1), materialize(toNullable(2))) AS not_in_res
SETTINGS transform_null_in = 1;

SELECT 'grouping_limit_by_all';
SELECT x, grouping(x) FROM (SELECT 1 AS x) GROUP BY ROLLUP(x) ORDER BY x, grouping(x) LIMIT 1 BY ALL;
