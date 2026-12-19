-- A `Dynamic` inside a container, and a `JSON`, can hold a point in time without a time zone,
-- which is written as text in the default time zone, as a `Dynamic` at the top level.

SET allow_time_zone_dependent_functions_in_keys = 0;

DROP TABLE IF EXISTS t_nested_dynamic;

CREATE TABLE t_nested_dynamic (a Array(Dynamic)) ENGINE = MergeTree ORDER BY toString(a); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_nested_dynamic (a Array(Dynamic)) ENGINE = MergeTree ORDER BY CAST(a AS String); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_nested_dynamic (a Tuple(x Dynamic, y UInt8)) ENGINE = MergeTree ORDER BY toString(a); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_nested_dynamic (a Array(Dynamic)) ENGINE = MergeTree ORDER BY concat(a, 'x'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_nested_dynamic (j JSON) ENGINE = MergeTree ORDER BY toString(j); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_nested_dynamic (d Dynamic) ENGINE = MergeTree ORDER BY toString(d); -- { serverError BAD_ARGUMENTS }

-- A container of values that are written in the same way everywhere is allowed.
CREATE TABLE t_nested_dynamic (a Array(UInt64)) ENGINE = MergeTree ORDER BY toString(a);
DROP TABLE t_nested_dynamic;

SET allow_time_zone_dependent_functions_in_keys = 1;
CREATE TABLE t_nested_dynamic (a Array(Dynamic)) ENGINE = MergeTree ORDER BY toString(a);
DROP TABLE t_nested_dynamic;
