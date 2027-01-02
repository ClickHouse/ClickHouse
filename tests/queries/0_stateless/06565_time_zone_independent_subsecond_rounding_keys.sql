-- `toStartOfSecond` and the subsecond rounding functions do not use a time zone,
-- so they are allowed in keys even when time-zone-dependent functions are not.

SET allow_time_zone_dependent_functions_in_keys = 0;

DROP TABLE IF EXISTS t_round;

CREATE TABLE t_round (ts DateTime64(6)) ENGINE = MergeTree ORDER BY toStartOfSecond(ts);
DROP TABLE t_round;

CREATE TABLE t_round (ts DateTime64(9)) ENGINE = MergeTree ORDER BY (toStartOfMillisecond(ts), toStartOfMicrosecond(ts), toStartOfNanosecond(ts));
DROP TABLE t_round;

CREATE TABLE t_round (ts DateTime64(6, 'Europe/Amsterdam')) ENGINE = MergeTree ORDER BY toStartOfSecond(ts);
DROP TABLE t_round;

CREATE TABLE t_round (ts DateTime64(6)) ENGINE = MergeTree ORDER BY toStartOfMillisecond(ts, 'Asia/Kolkata');
INSERT INTO t_round VALUES ('2020-01-01 00:00:00.123456');
SELECT count() FROM t_round;
DROP TABLE t_round;

-- Rounding that uses the time zone is still rejected.
CREATE TABLE t_round (ts DateTime64(6)) ENGINE = MergeTree ORDER BY toStartOfMinute(ts); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_round (ts DateTime64(6, 'Europe/Amsterdam')) ENGINE = MergeTree ORDER BY toStartOfHour(ts); -- { serverError BAD_ARGUMENTS }
