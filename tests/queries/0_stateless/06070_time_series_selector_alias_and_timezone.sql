-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- `timeSeriesSelector` reads an `ALIAS` column of the samples table, and returns the timestamps in the timezone of the `TimeSeries` table.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_alias;
CREATE TABLE ts_alias ENGINE = TimeSeries
SETTINGS version = 10, recent_samples_ttl_seconds = 0
SAMPLES INNER COLUMNS (raw_value Float64, value Float64 ALIAS raw_value)
TAGS INNER COLUMNS (id UInt64);

INSERT INTO FUNCTION timeSeriesTags(ts_alias) (id, metric_name, tags) VALUES (1, 'm', map('job', 'a'));
INSERT INTO FUNCTION timeSeriesTimeRanges(ts_alias) (id, min_time, max_time) VALUES (1, toDateTime64(0, 3), toDateTime64(100, 3));
INSERT INTO FUNCTION timeSeriesSamples(ts_alias) (id, timestamp, raw_value) VALUES (1, toDateTime64(0, 3), 42.);

SELECT value FROM timeSeriesSelector(ts_alias, 'm', 0, 100, 'timestamp_and_value');

DROP TABLE ts_alias;

DROP TABLE IF EXISTS ts_timezone;
CREATE TABLE ts_timezone (samples Array(Tuple(DateTime64(3, 'UTC'), Float64))) ENGINE = TimeSeries
SETTINGS version = 10, recent_samples_ttl_seconds = 0
SAMPLES INNER COLUMNS (timestamp DateTime64(3, 'Asia/Tokyo'));

INSERT INTO ts_timezone (metric_name, tags, samples) VALUES ('m', map('job', 'a'), [(toDateTime64(0, 3, 'UTC'), 42.)]);

SELECT timestamp, toTypeName(timestamp) FROM timeSeriesSelector(ts_timezone, 'm', 0, 100, 'timestamp_and_value');

DROP TABLE ts_timezone;
