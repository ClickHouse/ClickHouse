-- Functions that extract or round to a time of day have no value for a `Date` or `Date32` argument
-- (and the sub-second ones none for a `DateTime`), so they must reject it at analysis, not on the first row.

DROP TABLE IF EXISTS t;
CREATE TABLE t (d Date, d32 Date32, dt DateTime('UTC'), dt64 DateTime64(3, 'UTC')) ENGINE = Memory;

SELECT toHour(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toMinute(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toSecond(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toMillisecond(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toMicrosecond(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toNanosecond(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timezoneOffset(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toTimeWithFixedDate(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfSecond(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfMillisecond(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfMicrosecond(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfNanosecond(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfMinute(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfFiveMinutes(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfTenMinutes(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfFifteenMinutes(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfHour(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSlot(d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT toHour(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toMinute(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toSecond(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toMillisecond(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toMicrosecond(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toNanosecond(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timezoneOffset(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toTimeWithFixedDate(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfSecond(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfMillisecond(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfMicrosecond(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfNanosecond(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfMinute(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfFiveMinutes(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfTenMinutes(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfFifteenMinutes(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfHour(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSlot(d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT toStartOfSecond(dt) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfMillisecond(dt) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfMicrosecond(dt) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfNanosecond(dt) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfSecond(dt, 'UTC') FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT toSecond(d, 'UTC') FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfHour(d, 'UTC') FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT EXTRACT(SECOND FROM d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT EXTRACT(HOUR FROM d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toSecond(toNullable(d)) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toSecond(toLowCardinality(d)) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfHour(toLowCardinality(toNullable(d32))) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT dateName('hour', d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT dateName('minute', d) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT dateName('second', d32) FROM t; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfHour(d32) FROM t SETTINGS enable_extended_results_for_datetime_functions = 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toStartOfHour(d) FROM t SETTINGS enable_extended_results_for_datetime_functions = 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT toTime(d) FROM t SETTINGS use_legacy_to_time = 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A table expression over such a call is refused instead of making every later insert and merge fail.
DROP TABLE IF EXISTS m;
CREATE TABLE m (c2 Date) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO m VALUES ('2020-01-01');
INSERT INTO m VALUES ('2020-01-02');
ALTER TABLE m ADD INDEX i0 toSecond(c2) TYPE set(713); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
ALTER TABLE m ADD COLUMN h UInt8 MATERIALIZED toHour(c2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
INSERT INTO m VALUES ('2020-01-03');
OPTIMIZE TABLE m FINAL;
SELECT count() FROM m;
DROP TABLE m;

CREATE TABLE k (d Date) ENGINE = MergeTree ORDER BY toStartOfHour(d); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The values of these functions over date and time arguments are unchanged.
INSERT INTO t VALUES ('2020-01-02', '2020-01-02', '2020-01-02 03:04:05', '2020-01-02 03:04:05.678');

SELECT toHour(dt64), toMinute(dt64), toSecond(dt64), toMillisecond(dt64), toMicrosecond(dt64), toNanosecond(dt64), timezoneOffset(dt64) FROM t;
SELECT toTimeWithFixedDate(dt64), toStartOfSecond(dt64), toStartOfMillisecond(dt64), toStartOfMicrosecond(dt64), toStartOfNanosecond(dt64) FROM t;
SELECT toStartOfMinute(dt64), toStartOfFiveMinutes(dt64), toStartOfTenMinutes(dt64), toStartOfFifteenMinutes(dt64), toStartOfHour(dt64), timeSlot(dt64) FROM t;
SELECT toHour(dt), toMinute(dt), toSecond(dt), toMillisecond(dt), toMicrosecond(dt), toNanosecond(dt), timezoneOffset(dt) FROM t;
SELECT toTimeWithFixedDate(dt), toStartOfMinute(dt), toStartOfFiveMinutes(dt), toStartOfTenMinutes(dt), toStartOfFifteenMinutes(dt), toStartOfHour(dt), timeSlot(dt) FROM t;
SELECT toStartOfHour(dt64) FROM t SETTINGS enable_extended_results_for_datetime_functions = 1;
SELECT toSecond(INTERVAL 5 SECOND), toHour(INTERVAL 3 HOUR);
SELECT dateName('day', d), dateName('year', d32), dateName('second', dt), dateName('hour', dt64) FROM t;
SELECT toStartOfDay(d), toYear(d32), toUnixTimestamp(d, 'UTC'), toTime(d), toRelativeHourNum(d, 'UTC') FROM t;
SELECT toStartOfDay(d32) FROM t SETTINGS enable_extended_results_for_datetime_functions = 1;

DROP TABLE t;
