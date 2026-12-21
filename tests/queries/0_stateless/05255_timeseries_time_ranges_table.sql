-- Tags: no-fasttest, no-parallel-replicas
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.
-- Tag no-parallel-replicas: every parallel replica reads all rows of the table behind `timeSeriesTimeRanges`, so each row
-- is returned once per replica until https://github.com/ClickHouse/ClickHouse/pull/119350 is merged.
--
-- A TimeSeries table of version 8 to 12 stores the time range of each time series in the "time ranges" target table
-- (see TimeSeriesVersion.h).
-- The generation of the definition is covered by the unit test gtest_normalize_time_series_definition.cpp,
-- this test checks the write path and which tables the selector reads; the filtering of time series by their time ranges
-- is checked in 05255_timeseries_time_ranges_filter.sql.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';
SET log_queries = 1;

DROP TABLE IF EXISTS ts;
DROP TABLE IF EXISTS ts_no_ranges;

SELECT '-- a table has an inner time ranges table';
CREATE TABLE ts ENGINE = TimeSeries SETTINGS version = 12;
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.timeranges.%';

SELECT '-- an insert writes the time range of each inserted time series with samples';
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map('host', 'h1'), [(toDateTime64(1000, 3), 1.), (toDateTime64(1060, 3), 2.)]),
    ('m', map('host', 'h2'), [(toDateTime64(2000, 3), 3.)]),
    ('m', map('host', 'h3'), []);
SELECT min_time, max_time FROM timeSeriesTimeRanges(ts) ORDER BY min_time;

SELECT '-- a second insert extends the time range';
INSERT INTO ts (metric_name, tags, samples) VALUES ('m', map('host', 'h1'), [(toDateTime64(500, 3), 0.), (toDateTime64(1500, 3), 4.)]);

SELECT '-- a selector returns the samples of the matching time series in the time range, the ranges of a time series are not merged yet';
SELECT sum(length(samples)) FROM timeSeriesSelector(ts, 'm', min_time = 0, max_time = 2500, return_columns = 'id_samples') SETTINGS log_comment = 'ts_m';
SELECT sum(length(samples)) FROM timeSeriesSelector(ts, 'm{host="h1"}', min_time = 0, max_time = 2500, return_columns = 'id_samples') SETTINGS log_comment = 'ts_m_h1';

SELECT '-- the ranges of a time series are merged into one';
OPTIMIZE TABLE ts FINAL;
SELECT min_time, max_time FROM timeSeriesTimeRanges(ts) ORDER BY min_time;

SELECT '-- store_time_ranges = 0 disables the time ranges table';
CREATE TABLE ts_no_ranges ENGINE = TimeSeries SETTINGS version = 12, store_time_ranges = 0;
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner\_id.timeranges.%';
INSERT INTO ts_no_ranges (metric_name, tags, samples) VALUES
    ('m', map('host', 'h1'), [(toDateTime64(1000, 3), 1.), (toDateTime64(1060, 3), 2.)]),
    ('m', map('host', 'h2'), [(toDateTime64(2000, 3), 3.)]),
    ('m', map('host', 'h3'), []);
INSERT INTO ts_no_ranges (metric_name, tags, samples) VALUES ('m', map('host', 'h1'), [(toDateTime64(500, 3), 0.), (toDateTime64(1500, 3), 4.)]);
SELECT sum(length(samples)) FROM timeSeriesSelector(ts_no_ranges, 'm', min_time = 0, max_time = 2500, return_columns = 'id_samples') SETTINGS log_comment = 'ts_no_ranges_m';
SELECT sum(length(samples)) FROM timeSeriesSelector(ts_no_ranges, 'm{host="h1"}', min_time = 0, max_time = 2500, return_columns = 'id_samples') SETTINGS log_comment = 'ts_no_ranges_m_h1';

SELECT '-- the selector reads the time ranges table only if the table has one';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, arrayExists(t -> t LIKE '%.inner\_id.timeranges.%', tables) AS reads_time_ranges FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment IN ('ts_m', 'ts_m_h1', 'ts_no_ranges_m', 'ts_no_ranges_m_h1')
ORDER BY log_comment;

DROP TABLE ts_no_ranges;
DROP TABLE ts;
