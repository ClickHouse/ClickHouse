-- With `group_by_use_nulls`, the matchers of the projection are expanded before the other clauses are resolved,
-- and their `REPLACE` transformers must rewrite the other clauses exactly as without the setting.

SET enable_analyzer = 1;

-- `groupConcat(x, sep)` is `groupConcat(sep)(x)`: the overridden delimiter parameter is never resolved,
-- so its matcher does not rewrite HAVING.
SELECT 'groupConcat overridden delimiter';
SELECT groupConcat(toString(* REPLACE (100 AS c)))(toString(t.c), ',')
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY GROUPING SETS ((t.c)) HAVING c > 98 ORDER BY ALL SETTINGS group_by_use_nulls = 0;
SELECT groupConcat(toString(* REPLACE (100 AS c)))(toString(t.c), ',')
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY GROUPING SETS ((t.c)) HAVING c > 98 ORDER BY ALL SETTINGS group_by_use_nulls = 1;

-- The matchers of the `WITH FILL` expressions of a window are expanded together with the projection.
SELECT 'window WITH FILL';
SELECT count() OVER (ORDER BY max(t.c) WITH FILL FROM toUInt64(* REPLACE (100 AS c)) TO 200)
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY GROUPING SETS ((t.c)) HAVING c > 98 ORDER BY ALL SETTINGS group_by_use_nulls = 0;
SELECT count() OVER (ORDER BY max(t.c) WITH FILL FROM toUInt64(* REPLACE (100 AS c)) TO 200)
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY GROUPING SETS ((t.c)) HAVING c > 98 ORDER BY ALL SETTINGS group_by_use_nulls = 1;

-- A transformer valid only for the Nullable keys, whose result is not used inside an aggregate function.
SELECT 'nullable-only transformer';
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> tuple(x, count()))
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1;
-- If an aggregate function takes it, it is computed before the aggregation, where the key is not Nullable.
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> tuple(sum(x), x))
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

-- A replacement of a field that does not exist is not executed, and its matchers do not rewrite HAVING.
SELECT 'replacement of a missing field';
SELECT * APPLY (x -> tuple(x)) APPLY (x -> tuple(x.* REPLACE (max(COLUMNS('c') REPLACE (100 - c AS c)) AS missing)))
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY GROUPING SETS ((t.c)) HAVING c > 98 ORDER BY ALL SETTINGS group_by_use_nulls = 0;
SELECT * APPLY (x -> tuple(x)) APPLY (x -> tuple(x.* REPLACE (max(COLUMNS('c') REPLACE (100 - c AS c)) AS missing)))
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY GROUPING SETS ((t.c)) HAVING c > 98 ORDER BY ALL SETTINGS group_by_use_nulls = 1;

-- All the fields are excluded, so the `APPLY` transformer is not executed.
SELECT 'all fields excluded';
SELECT * APPLY (x -> CAST(tuple(x), 'Tuple(c UInt64)')) APPLY (x -> tuple(x.* EXCEPT (c) APPLY (y -> max(COLUMNS('c') REPLACE (100 - c AS c))), 1))
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY GROUPING SETS ((t.c)) HAVING c > 98 ORDER BY ALL SETTINGS group_by_use_nulls = 0;
SELECT * APPLY (x -> CAST(tuple(x), 'Tuple(c UInt64)')) APPLY (x -> tuple(x.* EXCEPT (c) APPLY (y -> max(COLUMNS('c') REPLACE (100 - c AS c))), 1))
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY GROUPING SETS ((t.c)) HAVING c > 98 ORDER BY ALL SETTINGS group_by_use_nulls = 1;

-- The `APPLY` transformer is executed once per field, and so are the mappings of its matchers.
SELECT 'execution per field';
SELECT * APPLY (x -> CAST(tuple(x, x), 'Tuple(c UInt64, d UInt64)')) APPLY (x -> tuple(x.* APPLY (y -> max(COLUMNS('c') REPLACE (100 - c AS c)))))
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY GROUPING SETS ((t.c)) HAVING c > 0 ORDER BY ALL SETTINGS group_by_use_nulls = 0;
SELECT * APPLY (x -> CAST(tuple(x, x), 'Tuple(c UInt64, d UInt64)')) APPLY (x -> tuple(x.* APPLY (y -> max(COLUMNS('c') REPLACE (100 - c AS c)))))
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY GROUPING SETS ((t.c)) HAVING c > 0 ORDER BY ALL SETTINGS group_by_use_nulls = 1;
