-- Tags: shard

-- A quoted `INTERPOLATE` target that contains a dot is a single name, as it is in the SELECT list. It used to be
-- split into parts, so a target named after an alias such as `a.b` was looked up as `a` and failed with
-- `UNKNOWN_IDENTIFIER`.

SELECT number + 10 AS `a.b`, number * 2 AS k FROM numbers(2) ORDER BY k WITH FILL INTERPOLATE (`a.b` AS 100);
SELECT number + 10 AS `a.b`, number * 2 AS k FROM numbers(2) ORDER BY k WITH FILL INTERPOLATE (`a.b` AS `a.b` + 100);
SELECT number + 10 AS `x.y.z`, number * 2 AS k FROM numbers(2) ORDER BY k WITH FILL INTERPOLATE (`x.y.z` AS `x.y.z` + 100);

-- A subcolumn of `Nested` is found by its full name.
DROP TABLE IF EXISTS t_interpolate_dotted_target;
CREATE TABLE t_interpolate_dotted_target (k UInt64, n Nested(x UInt64)) ENGINE = Memory;
INSERT INTO t_interpolate_dotted_target VALUES (0, [1]), (2, [3]);
SELECT n.x, k FROM t_interpolate_dotted_target ORDER BY k WITH FILL INTERPOLATE (`n.x` AS [100]);
DROP TABLE t_interpolate_dotted_target;

-- The target is written back quoted in the query sent to the shards.
SELECT * FROM remote('127.0.0.{1,2}', view(SELECT number + 10 AS `a.b`, number * 2 AS k FROM numbers(2) ORDER BY k WITH FILL INTERPOLATE (`a.b` AS `a.b` + 100))) ORDER BY k, `a.b`;
SELECT number + 10 AS `a.b`, number * 2 AS k FROM remote('127.0.0.1', numbers(2)) ORDER BY k WITH FILL INTERPOLATE (`a.b` AS `a.b` + 100) SETTINGS prefer_localhost_replica = 0;

-- A quoted name with a dot is not a qualified column name, as in the SELECT list. Such a target used to resolve to the
-- column and then interpolate nothing, because the selected column is named `number`.
SELECT t.number, t.number * 2 AS k FROM numbers(2) AS t ORDER BY k WITH FILL INTERPOLATE (`t.number` AS 100); -- { serverError UNKNOWN_IDENTIFIER }
