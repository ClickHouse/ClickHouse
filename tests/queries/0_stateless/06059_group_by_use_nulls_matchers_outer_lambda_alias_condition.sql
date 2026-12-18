-- A constant condition of `if`/`multiIf` that calls a lambda alias of an outer scope, as `1 = 1` with
-- `(x, y) -> x AS equals`, is folded by `resolveFunction`. The expansion of the matchers under `group_by_use_nulls`
-- must visit the branches in the same order, so the results match the ones with `group_by_use_nulls = 0`.

SET enable_analyzer = 1;

WITH (x, y) -> x AS equals
SELECT * FROM
(
    SELECT if(1 = 1, max(c), max(* REPLACE (0 AS c))) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 0
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 0;

WITH (x, y) -> x AS equals
SELECT * FROM
(
    SELECT if(1 = 1, max(c), max(* REPLACE (0 AS c))) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 1
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 0;

WITH (x, y) -> x AS equals
SELECT * FROM
(
    SELECT if(1 = 1, max(c), max(* REPLACE (0 AS c))) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 0
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 1;

WITH (x, y) -> x AS equals
SELECT * FROM
(
    SELECT if(1 = 1, max(c), max(* REPLACE (0 AS c))) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 1
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 1;

WITH (x, y) -> x AS equals
SELECT * FROM
(
    SELECT multiIf(1 = 1, max(c), max(* REPLACE (0 AS c))) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 0
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 0;

WITH (x, y) -> x AS equals
SELECT * FROM
(
    SELECT multiIf(1 = 1, max(c), max(* REPLACE (0 AS c))) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 1
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 0;

WITH (x, y) -> x AS equals
SELECT * FROM
(
    SELECT multiIf(1 = 1, max(c), max(* REPLACE (0 AS c))) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 0
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 1;

WITH (x, y) -> x AS equals
SELECT * FROM
(
    SELECT multiIf(1 = 1, max(c), max(* REPLACE (0 AS c))) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 1
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 1;

WITH (x, y) -> 0 AS equals
SELECT * FROM
(
    SELECT if(1 = 1, max(c), 100 + max(* REPLACE (0 AS c))) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 0
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 0;

WITH (x, y) -> 0 AS equals
SELECT * FROM
(
    SELECT if(1 = 1, max(c), 100 + max(* REPLACE (0 AS c))) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 1
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 0;

WITH (x, y) -> 0 AS equals
SELECT * FROM
(
    SELECT if(1 = 1, max(c), 100 + max(* REPLACE (0 AS c))) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 0
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 1;

WITH (x, y) -> 0 AS equals
SELECT * FROM
(
    SELECT if(1 = 1, max(c), 100 + max(* REPLACE (0 AS c))) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 1
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 1;

WITH (x, y) -> 0 AS equals
SELECT * FROM
(
    SELECT multiIf(1 = 1, max(c), 100 + max(* REPLACE (0 AS c))) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 0
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 0;

WITH (x, y) -> 0 AS equals
SELECT * FROM
(
    SELECT multiIf(1 = 1, max(c), 100 + max(* REPLACE (0 AS c))) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 1
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 0;

WITH (x, y) -> 0 AS equals
SELECT * FROM
(
    SELECT multiIf(1 = 1, max(c), 100 + max(* REPLACE (0 AS c))) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 0
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 1;

WITH (x, y) -> 0 AS equals
SELECT * FROM
(
    SELECT multiIf(1 = 1, max(c), 100 + max(* REPLACE (0 AS c))) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 1
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 1;

WITH (x, y) -> 0 AS equals
SELECT * FROM
(
    SELECT if(1 = 1, 100 + max(* REPLACE (0 AS c)), max(c)) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 0
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 0;

WITH (x, y) -> 0 AS equals
SELECT * FROM
(
    SELECT if(1 = 1, 100 + max(* REPLACE (0 AS c)), max(c)) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 1
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 0;

WITH (x, y) -> 0 AS equals
SELECT * FROM
(
    SELECT if(1 = 1, 100 + max(* REPLACE (0 AS c)), max(c)) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 0
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 1;

WITH (x, y) -> 0 AS equals
SELECT * FROM
(
    SELECT if(1 = 1, 100 + max(* REPLACE (0 AS c)), max(c)) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 1
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 1;

WITH (x, y) -> 0 AS equals
SELECT * FROM
(
    SELECT multiIf(1 = 1, 100 + max(* REPLACE (0 AS c)), max(c)) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 0
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 0;

WITH (x, y) -> 0 AS equals
SELECT * FROM
(
    SELECT multiIf(1 = 1, 100 + max(* REPLACE (0 AS c)), max(c)) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 1
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 0;

WITH (x, y) -> 0 AS equals
SELECT * FROM
(
    SELECT multiIf(1 = 1, 100 + max(* REPLACE (0 AS c)), max(c)) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 0
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 1;

WITH (x, y) -> 0 AS equals
SELECT * FROM
(
    SELECT multiIf(1 = 1, 100 + max(* REPLACE (0 AS c)), max(c)) AS r
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY GROUPING SETS ((t.c))
    ORDER BY ALL
    SETTINGS group_by_use_nulls = 1
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 1;
