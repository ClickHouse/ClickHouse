-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- Since version 14 of the TimeSeries table engine a time bucket of the samples tables and of the tags table includes its end:
-- it contains the timestamps in `(bucket - step, bucket]`, and the column `bucket` is the end of the bucket.
-- A bucket of an earlier version is `[bucket, bucket + step)`. Queries return the same results for both layouts.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_v14;
DROP TABLE IF EXISTS ts_v13;

-- The recent samples tables are disabled because their TTL would drop the old samples inserted below.
CREATE TABLE ts_v14 ENGINE = TimeSeries
SETTINGS version = 14, samples_bucket_step_seconds = 60, tags_bucket_step_seconds = 3600, recent_samples_ttl_seconds = 0;
CREATE TABLE ts_v13 ENGINE = TimeSeries
SETTINGS version = 13, samples_bucket_step_seconds = 60, tags_bucket_step_seconds = 3600, recent_samples_ttl_seconds = 0;

INSERT INTO ts_v14 (metric_name, tags, samples) VALUES
    ('m', map(), [(toDateTime64(3540, 3), 1.), (toDateTime64(3570, 3), 2.), (toDateTime64(3600, 3), 3.), (toDateTime64(3601, 3), 4.)]);
INSERT INTO ts_v13 (metric_name, tags, samples) VALUES
    ('m', map(), [(toDateTime64(3540, 3), 1.), (toDateTime64(3570, 3), 2.), (toDateTime64(3600, 3), 3.), (toDateTime64(3601, 3), 4.)]);

SELECT '-- version 14: the sample at 3600 is the last one of the bucket 3600';
SELECT toUnixTimestamp(bucket), arrayMap(s -> s.2, samples) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_v14) ORDER BY bucket;
SELECT toUnixTimestamp(bucket) FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_v14) GROUP BY ALL ORDER BY ALL;

SELECT '-- version 13: the sample at 3600 is the first one of the bucket 3600';
SELECT toUnixTimestamp(bucket), arrayMap(s -> s.2, samples) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_v13) ORDER BY bucket;
SELECT toUnixTimestamp(bucket) FROM timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_v13) GROUP BY ALL ORDER BY ALL;

SELECT '-- the same two samples of a range ending at 3600 are read from one row in version 14 and from two rows in version 13';
SELECT count(), sum(length(samples)) FROM timeSeriesSelector(ts_v14, 'm', 3541, 3600, 'samples');
SELECT count(), sum(length(samples)) FROM timeSeriesSelector(ts_v13, 'm', 3541, 3600, 'samples');

SELECT '-- PromQL windows ending at the boundaries of the buckets';
SELECT value FROM prometheusQuery(ts_v14, 'count_over_time(m[1m])', 3600);
SELECT value FROM prometheusQuery(ts_v13, 'count_over_time(m[1m])', 3600);
SELECT value FROM prometheusQuery(ts_v14, 'count_over_time(m[1m])', 3660);
SELECT value FROM prometheusQuery(ts_v13, 'count_over_time(m[1m])', 3660);

DROP TABLE ts_v14;
DROP TABLE ts_v13;

SELECT '-- the last bucket ends at the maximum of the timestamp type';
DROP TABLE IF EXISTS ts_uint32;
DROP TABLE IF EXISTS ts_ns;
CREATE TABLE ts_uint32 (samples Array(Tuple(UInt32, Float64))) ENGINE = TimeSeries SETTINGS version = 14, recent_samples_ttl_seconds = 0;
CREATE TABLE ts_ns (samples Array(Tuple(DateTime64(9), Float64))) ENGINE = TimeSeries SETTINGS version = 14, recent_samples_ttl_seconds = 0;
INSERT INTO ts_uint32 (metric_name, tags, samples) VALUES ('m', map(), [(4294967295, 1.)]);
INSERT INTO ts_ns (metric_name, tags, samples) VALUES ('m', map(), [(fromUnixTimestamp64Nano(9223372036854775807), 1.)]);
SELECT bucket FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_uint32);
SELECT toUnixTimestamp64Nano(bucket) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_ns);
SELECT sum(length(samples)) FROM timeSeriesSelector(ts_uint32, 'm', 4294967295, 4294967295, 'samples');
SELECT sum(length(samples)) FROM timeSeriesSelector(ts_ns, 'm', fromUnixTimestamp64Nano(9223372036854775807), fromUnixTimestamp64Nano(9223372036854775807), 'samples');
DROP TABLE ts_uint32;
DROP TABLE ts_ns;
