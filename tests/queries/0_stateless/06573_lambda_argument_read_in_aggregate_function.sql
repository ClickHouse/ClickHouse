-- An aggregate or window function is calculated before the lambda or the INTERPOLATE expression around it,
-- so it cannot read an argument of this lambda or a column of this INTERPOLATE.
-- Such a query must be refused under every name: `__table1.value` is the name that the planner gives to the column `value`.

CREATE TABLE narrow (value UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO narrow SELECT 1 FROM numbers(40);
CREATE TABLE wide (value UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO wide VALUES (10), (20);

SELECT arrayMap(x -> sum(x), [toUInt64(1)]) FROM narrow; -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(`__table1.value` -> sum(`__table1.value`), [toUInt64(1)]) FROM narrow; -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(x -> sum(x), [toUInt8(1)]) FROM wide; -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(`__table1.value` -> (sum(`__table1`.`value`) + `__table1.value`), [toUInt8(1)]) FROM wide AS `__table1`; -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(`__table1.value` -> (sum(t.value) + `__table1.value`), [toUInt8(1)]) FROM remote('127.0.0.1', currentDatabase(), 'wide') AS t; -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(x -> sum(arrayMap(y -> y + x, [value])[1]), [1]) FROM wide; -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(x -> count(x), [1, 2]) FROM wide; -- { serverError NOT_IMPLEMENTED }

SELECT arrayMap(`__table1.value` -> sum(`__table1.value`) OVER (), [toUInt8(1)]) FROM wide; -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(`__table1.value` -> sum(value) OVER (PARTITION BY `__table1.value`), [1]) FROM wide; -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(`__table1.value` -> row_number() OVER (ORDER BY `__table1.value`), [1]) FROM wide; -- { serverError NOT_IMPLEMENTED }

CREATE TABLE gaps (k UInt64, v UInt8) ENGINE = MergeTree ORDER BY k;
INSERT INTO gaps VALUES (1, 1), (1, 1), (3, 1);
SELECT k, sum(v) AS s FROM gaps GROUP BY k ORDER BY k WITH FILL INTERPOLATE (s AS max(s)); -- { serverError NOT_IMPLEMENTED }
SELECT k, sum(v) AS `__table1.v` FROM gaps GROUP BY k ORDER BY k WITH FILL INTERPOLATE (`__table1.v` AS max(`__table1.v`)); -- { serverError NOT_IMPLEMENTED }

CREATE TABLE with_projection (k UInt64, v UInt64, PROJECTION p (SELECT k, arrayMap(x -> sum(x), [1]) GROUP BY k)) ENGINE = MergeTree ORDER BY k; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE wide ADD PROJECTION p (SELECT arrayMap(`__table1.value` -> sum(`__table1.value`), [1]), sum(value)); -- { serverError NOT_IMPLEMENTED }

-- The argument belongs to a lambda inside the function.
SELECT arrayMap(x -> sum(arrayMap(x -> x + 1, [value])[1]) + x, [1]) FROM wide;
SELECT arrayMap(x -> sum(value) OVER (ORDER BY arrayMap(x -> x + value, [1])[1]) + x, [1]) AS r FROM wide ORDER BY r;

CREATE TABLE with_projection (k UInt64, v UInt64, PROJECTION p (SELECT k, sum(arrayMap(x -> x + v, [1])[1]) GROUP BY k)) ENGINE = MergeTree ORDER BY k;
INSERT INTO with_projection VALUES (1, 10), (1, 20);
SELECT k, sum(arrayMap(x -> x + v, [1])[1]) FROM with_projection GROUP BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, enable_parallel_replicas = 0;

-- The function reads the column: the lambda argument only has the name that the planner gives to this column.
-- With `parallel_replicas_plan_based = 0` the replicas get a query text with one name for both, and refuse it.
SELECT arrayMap(`__table1.value` -> (sum(t.value) + `__table1.value`), [toUInt8(1)]) FROM wide AS t SETTINGS enable_parallel_replicas = 0;

-- The argument is not read: the value is not needed, or the lambda is inlined.
SELECT arrayMap(x -> sum(if(1, value, x)), [1]), arrayMap(x -> any(toTypeName(x)), [1]) FROM wide;
SELECT value FROM (SELECT value, arrayMap(x -> sum(x) OVER (), [1]) AS unused FROM wide) ORDER BY value;
WITH x -> sum(x) AS f SELECT f(value), arrayMap(y -> f(value) + y, [1]) FROM wide;

-- A normal projection stores what its window functions read, but not the arguments of the lambdas around them.
CREATE TABLE with_windows
(
    k UInt64,
    v UInt8,
    PROJECTION beside (SELECT k, v, arrayMap(x -> x + sum(k) OVER (), [k]) WHERE k > 0 ORDER BY k),
    PROJECTION inside (SELECT k, v, arrayMap(x -> sum(x) OVER (), [k]) WHERE k > 0 ORDER BY k),
    PROJECTION planner_name (SELECT k, v, arrayMap(`__table1.v` -> sum(`__table1.v` + 1) OVER (), [k]) WHERE k > 0 ORDER BY k),
    PROJECTION column_name (SELECT k, arrayMap(v -> v + sum(k) OVER (), [k]), v WHERE k > 0 ORDER BY k)
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO with_windows VALUES (1, 10), (2, 20);
SELECT name, column, type FROM system.projection_parts_columns WHERE database = currentDatabase() AND table = 'with_windows' AND active ORDER BY name, column;
SELECT k, arrayMap(x -> x + sum(k) OVER (), [k]) FROM with_windows WHERE k > 0 ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, enable_parallel_replicas = 0;

DROP TABLE with_windows;
DROP TABLE with_projection;
DROP TABLE gaps;
DROP TABLE wide;
DROP TABLE narrow;
