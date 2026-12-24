-- `toDateTimeOrNull` and the similar functions with the basic parsing mode parse a point in time with
-- `cast_string_to_date_time_mode`, like `CAST`, so they depend on the configuration.
SET allow_unstable_functions_in_keys = 0;
SET allow_time_zone_dependent_functions_in_keys = 0;

DROP TABLE IF EXISTS t_stability;

CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY toDateTimeOrNull(s, 'UTC') SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY toDateTimeOrZero(s, 'UTC'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY toDateTime64OrNull(s, 3, 'UTC') SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }

-- The best effort parsers do not depend on the setting.
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY parseDateTimeBestEffortOrNull(s, 'UTC') SETTINGS allow_nullable_key = 1;
DROP TABLE t_stability;

-- A date is parsed in the same way with any mode.
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY toDateOrZero(s);
DROP TABLE t_stability;

-- A `CAST` to a `Dynamic` keeps a value of a type that is not a text in its type.
CREATE TABLE t_stability (d Dynamic) ENGINE = MergeTree ORDER BY dynamicType(CAST(d AS Dynamic(max_types = 16)));
DROP TABLE t_stability;
CREATE TABLE t_stability (ts DateTime) ENGINE = MergeTree ORDER BY dynamicType(CAST(ts AS Dynamic));
DROP TABLE t_stability;

-- A text is still parsed with the inference of its type.
CREATE TABLE t_stability (s String) ENGINE = MergeTree ORDER BY dynamicType(CAST(s AS Dynamic)); -- { serverError BAD_ARGUMENTS }

SELECT 'ok';
