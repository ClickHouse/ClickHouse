-- A `Dynamic` cast to a container converts its value by the conversion of its type, e.g. a text parsed into
-- a `DateTime` depends on `cast_string_to_date_time_mode`.
SET allow_unstable_functions_in_keys = 0;
SET allow_time_zone_dependent_functions_in_keys = 0;
SET allow_experimental_dynamic_type = 1;

DROP TABLE IF EXISTS t_stability;
CREATE TABLE t_stability (d Dynamic) ENGINE = MergeTree ORDER BY CAST(d AS Array(DateTime('UTC'))); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (d Dynamic) ENGINE = MergeTree ORDER BY CAST(d AS Tuple(DateTime('UTC'))); -- { serverError BAD_ARGUMENTS }
-- The text is parsed with the settings even if a time zone dependency is allowed, but a number is not.
SET allow_time_zone_dependent_functions_in_keys = 1;
CREATE TABLE t_stability (d Dynamic) ENGINE = MergeTree ORDER BY CAST(d AS Array(DateTime('UTC'))); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (d Dynamic) ENGINE = MergeTree ORDER BY CAST(d AS Array(UInt64));
DROP TABLE t_stability;
SET allow_time_zone_dependent_functions_in_keys = 0;

-- A text parsed into a container depends both on the settings and on the time zone of the points in time inside it.
SET allow_unstable_functions_in_keys = 1;
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY CAST(s AS Array(DateTime)); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY CAST(s AS Array(DateTime('UTC')));
DROP TABLE t_stability;
SET allow_unstable_functions_in_keys = 0;

-- An implicitly created minmax index over the expression of an `ALIAS` column is checked as well.
CREATE TABLE t_stability (ts DateTime64(6, 'UTC'), s String ALIAS toString(ts))
ENGINE = MergeTree ORDER BY tuple() SETTINGS add_minmax_index_for_string_columns = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (ts DateTime('UTC'), s String ALIAS toString(ts))
ENGINE = MergeTree ORDER BY tuple() SETTINGS add_minmax_index_for_string_columns = 1;
DROP TABLE t_stability;
