-- The largest `DateTime` value, 4294967295, is in range: `date_time_overflow_behavior = 'throw'`
-- must not reject it, neither in `CAST` nor in an `IN` set built from a typed constant.

SET date_time_overflow_behavior = 'throw';

SELECT CAST(toDateTime64('2106-02-07 06:28:15', 3, 'UTC') AS DateTime('UTC'));
SELECT toDateTime('2106-02-07 06:28:15', 'UTC') IN (toDateTime64('2106-02-07 06:28:15', 3, 'UTC'));
SELECT toDateTime('2106-02-07 06:28:14', 'UTC') IN (toDateTime64('2106-02-07 06:28:15', 3, 'UTC'));

DROP TABLE IF EXISTS t_datetime_upper_boundary;
CREATE TABLE t_datetime_upper_boundary (d DateTime('UTC')) ENGINE = MergeTree ORDER BY d;
INSERT INTO t_datetime_upper_boundary VALUES ('2106-02-07 06:28:15'), ('2106-02-07 06:28:14');
SELECT d FROM t_datetime_upper_boundary WHERE d IN (toDateTime64('2106-02-07 06:28:15', 3, 'UTC'));
DROP TABLE t_datetime_upper_boundary;

-- One second past the range still throws.
SELECT CAST(toDateTime64('2106-02-07 06:28:16', 3, 'UTC') AS DateTime('UTC')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
