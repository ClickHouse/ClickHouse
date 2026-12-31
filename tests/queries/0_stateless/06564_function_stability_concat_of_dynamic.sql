-- `arrayConcat` and `mapConcat` of `Dynamic` arguments in keys: the stability is asked about the `Dynamic` arguments themselves,
-- which are not arrays or maps. The answer is for any arguments (a conversion that can depend on the default time zone),
-- instead of an exception of the type check.

SET allow_unstable_functions_in_keys = 0;
SET allow_time_zone_dependent_functions_in_keys = 1;

DROP TABLE IF EXISTS t_concat_dynamic;
DROP TABLE IF EXISTS t_map_concat_dynamic;

CREATE TABLE t_concat_dynamic (a Dynamic) ENGINE = MergeTree ORDER BY CAST(arrayConcat(a, a) AS Array(UInt64));
INSERT INTO t_concat_dynamic SELECT [toUInt64(1), toUInt64(2)];
SELECT CAST(arrayConcat(a, a) AS Array(UInt64)) FROM t_concat_dynamic;
-- An unrelated alteration checks the existing key again.
ALTER TABLE t_concat_dynamic ADD COLUMN n UInt32;
SELECT * FROM t_concat_dynamic;

CREATE TABLE t_map_concat_dynamic (m Dynamic) ENGINE = MergeTree ORDER BY CAST(mapConcat(m, m) AS Map(String, UInt64));
INSERT INTO t_map_concat_dynamic SELECT map('x', toUInt64(1));
SELECT CAST(mapConcat(m, m) AS Map(String, UInt64)) FROM t_map_concat_dynamic;
ALTER TABLE t_map_concat_dynamic ADD COLUMN n UInt32;
SELECT * FROM t_map_concat_dynamic;

DROP TABLE t_concat_dynamic;
DROP TABLE t_map_concat_dynamic;

-- The `Dynamic` can hold arrays of dates, which are converted to the type of points in time of the other argument.
SET allow_time_zone_dependent_functions_in_keys = 0;
CREATE TABLE t_concat_dynamic (a Dynamic, b Array(DateTime)) ENGINE = MergeTree ORDER BY CAST(arrayConcat(a, b) AS Array(UInt64)); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_map_concat_dynamic (m Dynamic) ENGINE = MergeTree ORDER BY CAST(mapConcat(m, m) AS Map(String, UInt64)); -- { serverError BAD_ARGUMENTS }
