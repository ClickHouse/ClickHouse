-- A call of `concat` without arguments is a constant empty string: it does not depend on a time zone.
SET allow_unstable_functions_in_keys = 0;
SET allow_time_zone_dependent_functions_in_keys = 0;

DROP TABLE IF EXISTS t_zero_args;
CREATE TABLE t_zero_args (x UInt8) ENGINE = MergeTree ORDER BY concat(toString(x), concat());
DROP TABLE t_zero_args;
CREATE TABLE t_zero_args (x UInt8) ENGINE = MergeTree ORDER BY concat(toString(x), concatAssumeInjective());
DROP TABLE t_zero_args;

-- The text of a `DateTime` without a time zone is still rejected.
CREATE TABLE t_zero_args (ts DateTime) ENGINE = MergeTree ORDER BY concat(ts, concat()); -- { serverError BAD_ARGUMENTS }
