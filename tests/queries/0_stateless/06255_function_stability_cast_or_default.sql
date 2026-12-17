-- `accurateCastOrDefault` and the `to*OrDefault` functions convert with an internal `accurateCastOrNull`, which is not
-- a node of the expression, so they report the stability of that conversion themselves.
SET allow_unstable_functions_in_keys = 0;
SET allow_time_zone_dependent_functions_in_keys = 0;

DROP TABLE IF EXISTS t_stability;

-- A text parsed into a point in time depends on `cast_string_to_date_time_mode`.
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY toDateTimeOrDefault(s, 'UTC'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY toDateTime64OrDefault(s, 3, 'UTC'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY accurateCastOrDefault(s, 'DateTime(\'UTC\')'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY accurateCastOrDefault(s, 'DateTime(\'UTC\')', toDateTime(0, 'UTC')); -- { serverError BAD_ARGUMENTS }

-- A point in time written as a text depends on the default time zone.
CREATE TABLE t_stability (t DateTime) ENGINE = MergeTree ORDER BY accurateCastOrDefault(t, 'String'); -- { serverError BAD_ARGUMENTS }

-- A calendar date and a number do not depend on anything.
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY toDateOrDefault(s);
DROP TABLE t_stability;
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY toUInt32OrDefault(s);
DROP TABLE t_stability;
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY accurateCastOrDefault(s, 'Int64', toInt64(-1));
DROP TABLE t_stability;
CREATE TABLE t_stability (t DateTime('UTC')) ENGINE = MergeTree ORDER BY accurateCastOrDefault(t, 'UInt32');
DROP TABLE t_stability;

-- The same with the setting that allows it.
SET allow_unstable_functions_in_keys = 1;
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY toDateTimeOrDefault(s, 'UTC');
DROP TABLE t_stability;

SELECT 'ok';
