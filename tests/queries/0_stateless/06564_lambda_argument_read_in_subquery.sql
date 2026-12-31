-- A subquery cannot read an argument of a lambda around it, or a column of an INTERPOLATE around it.
-- Such a query must be refused under every name, also when the subquery has an action node with the same name:
-- `1_UInt8` is the name of the literal `1`, `__table1.number` is the name of the column `number`,
-- `__grouping_set` is the name of the column with the number of the grouping set.

SELECT arrayMap(x -> (SELECT x), [1]); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(`1_UInt8` -> (SELECT any(1 + `1_UInt8`) FROM numbers(1)), [number + 10]) FROM numbers(3); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(`__table1.number` -> (SELECT (max(number * 2), max(`__table1.number` * 2)) FROM numbers(2)), [number + 10]) FROM numbers(1); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(`1_UInt8` -> number IN (SELECT 1 + `1_UInt8`), [5]) FROM numbers(3); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(`1_UInt8` -> EXISTS (SELECT 1 WHERE 1 + `1_UInt8` = 6), [5]); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(`1_UInt8` -> (SELECT sum(c) FROM (SELECT 1 AS c UNION ALL SELECT 1 + `1_UInt8`)), [number + 10]) FROM numbers(1); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(`1_UInt8` -> (SELECT arrayMap(y -> 1 + `1_UInt8` + y, [1])[1]), [number + 10]) FROM numbers(1); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(`1_UInt8` -> (SELECT sum(c) FROM (SELECT 1) ARRAY JOIN [1 + `1_UInt8`] AS c), [number + 10]) FROM numbers(1); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(`1_UInt8` -> (WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 1 + `1_UInt8`) SELECT max(n) FROM r), [number + 4]) FROM numbers(1); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(__grouping_set -> (SELECT __grouping_set FROM numbers(1) GROUP BY GROUPING SETS ((number), ()) LIMIT 1), [100]); -- { serverError NOT_IMPLEMENTED }

CREATE TABLE tab (a UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO tab SELECT number FROM numbers(10);
SELECT arrayMap(`1_UInt8` -> (SELECT count() FROM tab PREWHERE a = 1 + `1_UInt8`), [100]); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(`1_UInt8` -> (SELECT count() FROM tab WHERE indexHint(a = 1 + `1_UInt8`)), [100]); -- { serverError NOT_IMPLEMENTED }
DROP TABLE tab;

SELECT number AS n, number AS `1_UInt8` FROM numbers(2) ORDER BY n WITH FILL TO 4 INTERPOLATE (`1_UInt8` AS (SELECT any(1 + `1_UInt8`) FROM numbers(1))); -- { serverError NOT_IMPLEMENTED }
SELECT number AS n, number AS __grouping_set FROM numbers(2) ORDER BY n WITH FILL TO 4 INTERPOLATE (__grouping_set AS (SELECT __grouping_set FROM numbers(1) GROUP BY ROLLUP(number) LIMIT 1)); -- { serverError NOT_IMPLEMENTED }

-- The argument is not read: the value is not needed, or the lambda is inlined.
SELECT arrayMap(x -> (SELECT toTypeName(x)), [1]);
SELECT arrayMap(x -> (SELECT x AND 0), [1]);
SELECT arrayMap(x -> (SELECT if(1, 2, x)), [1]);
SELECT arrayMap(x -> (SELECT sum(number) FROM (SELECT number, x FROM numbers(3))), [1]);
WITH x -> (SELECT x) AS f SELECT f(7);

-- The argument belongs to a lambda inside the subquery.
SELECT arrayMap(x -> (SELECT arraySum(arrayMap(x -> x + 1, [1, 2]))) + x, [1]);

-- The subquery reads its own grouping set number.
SELECT arrayMap(__grouping_set -> (SELECT grouping(number) AS g FROM numbers(1) GROUP BY GROUPING SETS ((number), ()) ORDER BY g DESC LIMIT 1) + __grouping_set, [10]);

-- An INTERPOLATE expression reads its own column and an alias of another expression.
SELECT number AS n, number AS v, number AS w FROM numbers(2) ORDER BY n WITH FILL TO 4 INTERPOLATE (w AS d, v AS (v + 1 AS d));
