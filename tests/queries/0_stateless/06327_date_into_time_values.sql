SET allow_experimental_time_time64_type = 1;
SET session_timezone = 'UTC';

-- Dates have no time of day, even before the epoch or beyond the Int32 timestamp range.
SELECT toInt32(t), t64, toTypeName(t64)
FROM values('t Time, t64 Time64(3)', (toDate('2020-01-01'), toDate32('2200-01-01')));

SELECT toInt32(t), t64
FROM values('t Time, t64 Time64(6)', (toDate32('1960-01-01'), toDate('2020-01-01')));

SELECT a = CAST([toDate('2020-01-01')] AS Array(Time)), toInt32(t.1)
FROM values('a Array(Time), t Tuple(Time)', ([toDate('2020-01-01')], tuple(toDate32('2200-01-01'))));

CREATE TEMPORARY TABLE time_values (m Map(String, Time64(3)));
INSERT INTO time_values VALUES (map('k', toDate('2020-01-01')));
SELECT m['k'] FROM time_values;
