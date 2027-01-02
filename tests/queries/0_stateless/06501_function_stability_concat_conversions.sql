-- `arrayConcat`, `mapConcat` and `concat` of arrays, maps, or arrays with added elements convert the arguments
-- to the common result type with `CAST`. A `Date` converted to a `DateTime` depends on the default time zone.

SET allow_time_zone_dependent_functions_in_keys = 0;
SET function_concat_appends_elements_to_arrays_and_tuples = 1;

DROP TABLE IF EXISTS t_concat;

CREATE TABLE t_concat (d Date, ts DateTime) ENGINE = MergeTree ORDER BY toUInt32(concat([d], [ts])[1]); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_concat (d Date, ts DateTime) ENGINE = MergeTree ORDER BY toUInt32(arrayConcat([d], [ts])[1]); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_concat (d Date, ts DateTime) ENGINE = MergeTree ORDER BY toUInt32(concat([d], ts)[1]); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_concat (d Date, ts DateTime) ENGINE = MergeTree ORDER BY toUInt32(concat(map('x', d), map('y', ts))['x']); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_concat (d Date, ts DateTime) ENGINE = MergeTree ORDER BY toUInt32(mapConcat(map('x', d), map('y', ts))['x']); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_concat (d Date, ts DateTime, INDEX idx arrayConcat([d], [ts]) TYPE bloom_filter) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }

-- No conversion: the same types, or a conversion that does not take a time zone.
CREATE TABLE t_concat (a Array(DateTime), b Array(DateTime), ts DateTime, m Map(String, DateTime), n Map(String, DateTime), x UInt8, y UInt64, d Date)
    ENGINE = MergeTree
    ORDER BY (concat(a, b), arrayConcat(a, b), concat(a, ts), concat(m, n), mapConcat(m, n), arrayConcat([x], [y]), concat([x], y), arrayConcat([d], [d]), concat([d], toDate32(d)));
DROP TABLE t_concat;

-- The conversion in the time zone of the result type is allowed.
CREATE TABLE t_concat (d Date, ts DateTime('UTC')) ENGINE = MergeTree ORDER BY toUInt32(concat([d], [ts])[1]);
DROP TABLE t_concat;

-- With the setting, the key is allowed.
SET allow_time_zone_dependent_functions_in_keys = 1;
CREATE TABLE t_concat (d Date, ts DateTime) ENGINE = MergeTree ORDER BY toUInt32(concat([d], [ts])[1]);
DROP TABLE t_concat;

SELECT 'Ok';
