-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.
--
-- The arguments `min_time` and `max_time` of table function `timeSeriesSelector` have at least millisecond precision even if
-- the timestamps in the table are `DateTime` or `UInt32`: the time range is converted to the type of the table with the bounds
-- rounded towards the inside of the range, and it is intersected with the range of the timestamp type of the table, because
-- `DateTime` and `UInt32` can't hold timestamps before 1970 or after 2106. The returned columns keep the types of the table.
-- Tables storing timestamps as `DateTime64` are covered by 05232_timeseries_selector_time_range_scale.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_dt;
DROP TABLE IF EXISTS ts_u32;

CREATE TABLE ts_dt (samples Array(Tuple(DateTime('UTC'), Float64))) ENGINE = TimeSeries;
CREATE TABLE ts_u32 (samples Array(Tuple(UInt32, Float32))) ENGINE = TimeSeries;

INSERT INTO ts_dt (metric_name, tags, samples) VALUES ('up', {'job': 'j'}, [(toDateTime(0, 'UTC'), 0), (toDateTime(1000, 'UTC'), 1), (toDateTime(1001, 'UTC'), 2), (toDateTime(1002, 'UTC'), 3), (toDateTime(1003, 'UTC'), 4), (toDateTime(4294967295, 'UTC'), 5)]);
INSERT INTO ts_u32 (metric_name, tags, samples) VALUES ('up', {'job': 'j'}, [(0, 0), (1000, 1), (1001, 2), (1002, 3), (1003, 4), (4294967295, 5)]);

SELECT '-- The returned samples keep the types of the table';
DESCRIBE timeSeriesSelector(ts_dt, 'up', min_time = 1000.5, max_time = 1002.5, return_columns = 'id_samples');
DESCRIBE timeSeriesSelector(ts_u32, 'up', min_time = 1000.5, max_time = 1002.5, return_columns = 'id_samples');

SELECT '-- [1000.5, 1002.5] selects the samples at 1001 and 1002';
SELECT sample.1 AS timestamp, sample.2 AS value FROM (SELECT arrayJoin(samples) AS sample FROM timeSeriesSelector(ts_dt, 'up', min_time = 1000.5, max_time = 1002.5, return_columns = 'id_samples')) ORDER BY timestamp;

SELECT '-- The bounds are inclusive at millisecond precision';
SELECT sample.1 AS timestamp, sample.2 AS value FROM (SELECT arrayJoin(samples) AS sample FROM timeSeriesSelector(ts_dt, 'up', min_time = 1001, max_time = 1002, return_columns = 'id_samples')) ORDER BY timestamp;
SELECT sample.1 AS timestamp, sample.2 AS value FROM (SELECT arrayJoin(samples) AS sample FROM timeSeriesSelector(ts_dt, 'up', min_time = 1001.001, max_time = 1001.999, return_columns = 'id_samples')) ORDER BY timestamp;

SELECT '-- String arguments';
SELECT sample.1 AS timestamp, sample.2 AS value FROM (SELECT arrayJoin(samples) AS sample FROM timeSeriesSelector(ts_dt, 'up', min_time = '1970-01-01 00:16:40.5', max_time = '1970-01-01 00:16:42.5', return_columns = 'id_samples')) ORDER BY timestamp;
SELECT sample.1 AS timestamp, sample.2 AS value FROM (SELECT arrayJoin(samples) AS sample FROM timeSeriesSelector(ts_u32, 'up', min_time = '1000.5', max_time = '1002.5', return_columns = 'id_samples')) ORDER BY timestamp;

SELECT '-- The range is checked before the conversion to the scale of the table';
SELECT sum(length(samples)) FROM timeSeriesSelector(ts_dt, 'up', min_time = 1002.5, max_time = 1000.5, return_columns = 'id_samples'); -- { serverError BAD_ARGUMENTS }

SELECT '-- The time range is before 1970';
SELECT sum(length(samples)) FROM timeSeriesSelector(ts_dt, 'up', min_time = -100, max_time = -50, return_columns = 'id_samples');
SELECT sum(length(samples)) FROM timeSeriesSelector(ts_u32, 'up', min_time = -100, max_time = -0.001, return_columns = 'id_samples');

SELECT '-- The time range starts before 1970 and reaches the samples at 0 and 1000';
SELECT sample.1 AS timestamp, sample.2 AS value FROM (SELECT arrayJoin(samples) AS sample FROM timeSeriesSelector(ts_dt, 'up', min_time = -100, max_time = 1000.5, return_columns = 'id_samples')) ORDER BY timestamp;

SELECT '-- The time range is after 2106';
SELECT sum(length(samples)) FROM timeSeriesSelector(ts_dt, 'up', min_time = 4294967296, max_time = 5000000000, return_columns = 'id_samples');
SELECT sum(length(samples)) FROM timeSeriesSelector(ts_u32, 'up', min_time = 4294967295.001, max_time = 5000000000, return_columns = 'id_samples');

SELECT '-- The time range ends after 2106 and reaches the samples at 1003 and 4294967295';
SELECT sample.1 AS timestamp, sample.2 AS value FROM (SELECT arrayJoin(samples) AS sample FROM timeSeriesSelector(ts_dt, 'up', min_time = 1002.5, max_time = 5000000000, return_columns = 'id_samples')) ORDER BY timestamp;

SELECT '-- The time range covers the whole range of the type';
SELECT sum(length(samples)) FROM timeSeriesSelector(ts_dt, 'up', min_time = -5000000000, max_time = 5000000000, return_columns = 'id_samples');
SELECT sum(length(samples)) FROM timeSeriesSelector(ts_u32, 'up', min_time = -5000000000, max_time = 5000000000, return_columns = 'id_samples');

DROP TABLE ts_dt;
DROP TABLE ts_u32;
