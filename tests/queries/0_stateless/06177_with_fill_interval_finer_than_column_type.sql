-- An `INTERVAL` step of a kind finer than the `ORDER BY` column type is a whole number of seconds of `DateTime` and of
-- days of `Date` and `Date32`. Such a step used to add no rows (or throw `BAD_GET`), and a `STALENESS` of such a kind
-- used to bound the filling at a value in the finer unit, far past the data.

SELECT 'DateTime';
SELECT groupArray(toUnixTimestamp(t)) FROM (SELECT toDateTime(arrayJoin([0, 3]), 'UTC') AS t ORDER BY t WITH FILL STEP INTERVAL 1000 MILLISECOND);
SELECT groupArray(toUnixTimestamp(t)) FROM (SELECT toDateTime(arrayJoin([0, 3]), 'UTC') AS t ORDER BY t WITH FILL STEP INTERVAL 1000000 MICROSECOND);
SELECT groupArray(toUnixTimestamp(t)) FROM (SELECT toDateTime(arrayJoin([0, 3]), 'UTC') AS t ORDER BY t WITH FILL STEP INTERVAL 1000000000 NANOSECOND);
SELECT groupArray(toUnixTimestamp(t)) FROM (SELECT toDateTime(arrayJoin([0, 6]), 'UTC') AS t ORDER BY t WITH FILL STEP INTERVAL 2000 MILLISECOND);
SELECT groupArray(toUnixTimestamp(t)) FROM (SELECT toDateTime(arrayJoin([0, 3]), 'UTC') AS t ORDER BY t DESC WITH FILL STEP INTERVAL -1000 MILLISECOND);
SELECT groupArray(toUnixTimestamp(t)) FROM (SELECT toDateTime(2, 'UTC') AS t ORDER BY t WITH FILL FROM toDateTime(0, 'UTC') TO toDateTime(5, 'UTC') STEP INTERVAL 1000 MILLISECOND);

SELECT 'Date and Date32';
SELECT groupArray(d) FROM (SELECT toDate('2020-01-01') + arrayJoin([0, 2]) AS d ORDER BY d WITH FILL STEP INTERVAL 24 HOUR);
SELECT groupArray(d) FROM (SELECT toDate32('2020-01-01') + arrayJoin([0, 2]) AS d ORDER BY d WITH FILL STEP INTERVAL 1440 MINUTE);
SELECT groupArray(d) FROM (SELECT toDate('2020-01-01') + arrayJoin([0, 2]) AS d ORDER BY d WITH FILL STEP INTERVAL 86400 SECOND);
SELECT groupArray(d) FROM (SELECT toDate32('2020-01-01') + arrayJoin([0, 2]) AS d ORDER BY d WITH FILL STEP INTERVAL 86400000 MILLISECOND);
SELECT groupArray(d) FROM (SELECT toDate('2020-01-01') + arrayJoin([0, 4]) AS d ORDER BY d WITH FILL STEP INTERVAL 48 HOUR);
SELECT groupArray(d) FROM (SELECT toDate32('1900-01-01') + arrayJoin([0, 2]) AS d ORDER BY d DESC WITH FILL STEP INTERVAL -24 HOUR);
SELECT groupArray(d) FROM (SELECT toDate('2020-01-02') AS d ORDER BY d WITH FILL FROM toDate('2020-01-01') TO toDate('2020-01-04') STEP INTERVAL 24 HOUR);

SELECT 'columns of a table';
DROP TABLE IF EXISTS t_fill_finer_step;
CREATE TABLE t_fill_finer_step (t DateTime('UTC'), d Date) ENGINE = MergeTree ORDER BY t;
INSERT INTO t_fill_finer_step VALUES (0, '2020-01-01'), (3, '2020-01-03');
SELECT groupArray(toUnixTimestamp(t)) FROM (SELECT t FROM t_fill_finer_step ORDER BY t WITH FILL STEP INTERVAL 1000 MILLISECOND);
SELECT groupArray(d) FROM (SELECT d FROM t_fill_finer_step ORDER BY d WITH FILL STEP INTERVAL 24 HOUR);
DROP TABLE t_fill_finer_step;

SELECT 'STALENESS is rounded away from zero to whole units';
SELECT groupArray(toUnixTimestamp(t)) FROM (SELECT toDateTime(arrayJoin([0, 3]), 'UTC') AS t ORDER BY t WITH FILL STALENESS INTERVAL 1500 MILLISECOND);
SELECT groupArray(d) FROM (SELECT toDate('2020-01-01') + arrayJoin([0, 5]) AS d ORDER BY d WITH FILL STALENESS INTERVAL 36 HOUR);
SELECT groupArray(d) FROM (SELECT toDate32('2020-01-01') + arrayJoin([0, 5]) AS d ORDER BY d DESC WITH FILL STALENESS INTERVAL -36 HOUR);

SELECT 'a FROM bound is walked to the boundary of the column type';
SELECT groupArray(toUnixTimestamp(t)) FROM (SELECT toDateTime(4294967290, 'UTC') AS t ORDER BY t WITH FILL FROM toDateTime(4294967290, 'UTC') TO 4294967300 STEP INTERVAL 10000 MILLISECOND);
SELECT groupArray(toUnixTimestamp(t)) FROM (SELECT toDateTime(4294967290, 'UTC') AS t ORDER BY t WITH FILL FROM toDateTime(4294967290, 'UTC') TO 4294967300 STEP INTERVAL 3000 MILLISECOND); -- { serverError INVALID_WITH_FILL_EXPRESSION }
SELECT groupArray(d) FROM (SELECT toDate(65530) AS d ORDER BY d WITH FILL FROM toDate(65530) TO 65536 STEP INTERVAL 24 HOUR);
SELECT groupArray(d) FROM (SELECT toDate(65530) AS d ORDER BY d WITH FILL FROM toDate(65530) TO 65540 STEP INTERVAL 24 HOUR); -- { serverError INVALID_WITH_FILL_EXPRESSION }

SELECT 'a step that is not a whole number of units is rejected';
SELECT * FROM (SELECT toDateTime(arrayJoin([0, 3]), 'UTC') AS t ORDER BY t WITH FILL STEP INTERVAL 1500 MILLISECOND) FORMAT Null; -- { serverError INVALID_WITH_FILL_EXPRESSION }
SELECT * FROM (SELECT toDateTime(arrayJoin([0, 3]), 'UTC') AS t ORDER BY t WITH FILL STEP INTERVAL 1 MILLISECOND) FORMAT Null; -- { serverError INVALID_WITH_FILL_EXPRESSION }
SELECT * FROM (SELECT toDate('2020-01-01') + arrayJoin([0, 2]) AS d ORDER BY d WITH FILL STEP INTERVAL 25 HOUR) FORMAT Null; -- { serverError INVALID_WITH_FILL_EXPRESSION }
SELECT * FROM (SELECT toDate32('2020-01-01') + arrayJoin([0, 2]) AS d ORDER BY d WITH FILL STEP INTERVAL 90000 SECOND) FORMAT Null; -- { serverError INVALID_WITH_FILL_EXPRESSION }
-- A step shorter than a day is rejected over `Date` and `Date32`, as before.
SELECT * FROM (SELECT toDate('2020-01-01') + arrayJoin([0, 2]) AS d ORDER BY d WITH FILL STEP INTERVAL 23 HOUR) FORMAT Null; -- { serverError INVALID_WITH_FILL_EXPRESSION }
SELECT * FROM (SELECT toDate32('2020-01-01') + arrayJoin([0, 2]) AS d ORDER BY d WITH FILL STEP INTERVAL 1000 MILLISECOND) FORMAT Null; -- { serverError INVALID_WITH_FILL_EXPRESSION }
