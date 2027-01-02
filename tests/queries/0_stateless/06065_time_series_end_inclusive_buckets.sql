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
SELECT count(), sum(length(samples)) FROM timeSeriesSelector(ts_v14, 'm', min_time = 3541, max_time = 3600, return_columns = 'id_samples');
SELECT count(), sum(length(samples)) FROM timeSeriesSelector(ts_v13, 'm', min_time = 3541, max_time = 3600, return_columns = 'id_samples');

SELECT '-- PromQL windows ending at the boundaries of the buckets';
SELECT value FROM prometheusQuery(ts_v14, 'count_over_time(m[1m])', time = 3600);
SELECT value FROM prometheusQuery(ts_v13, 'count_over_time(m[1m])', time = 3600);
SELECT value FROM prometheusQuery(ts_v14, 'count_over_time(m[1m])', time = 3660);
SELECT value FROM prometheusQuery(ts_v13, 'count_over_time(m[1m])', time = 3660);

DROP TABLE ts_v14;
DROP TABLE ts_v13;

SELECT '-- samples at the limits of the timestamp type: the last bucket ends at the maximum of the type';
DROP TABLE IF EXISTS ts_uint32;
DROP TABLE IF EXISTS ts_ns;
CREATE TABLE ts_uint32 (samples Array(Tuple(UInt32, Float64))) ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
CREATE TABLE ts_ns (samples Array(Tuple(DateTime64(9), Float64))) ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_uint32 (metric_name, tags, samples) VALUES ('m', map(), [(0, 1.), (4294967295, 2.)]);
INSERT INTO ts_ns (metric_name, tags, samples) VALUES ('m', map(), [(fromUnixTimestamp64Nano(-9223372036854775808), 1.), (fromUnixTimestamp64Nano(9223372036854775807), 2.)]);
SELECT bucket, arrayMap(s -> s.2, samples) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_uint32) ORDER BY bucket;
SELECT toUnixTimestamp64Nano(bucket), arrayMap(s -> s.2, samples) FROM timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_ns) ORDER BY bucket;
SELECT arrayMap(s -> s.2, samples) FROM timeSeriesSelector(ts_uint32, 'm', min_time = 0, max_time = 0, return_columns = 'id_samples');
SELECT arrayMap(s -> s.2, samples) FROM timeSeriesSelector(ts_uint32, 'm', min_time = 4294967295, max_time = 4294967295, return_columns = 'id_samples');
SELECT arrayMap(s -> s.2, samples) FROM timeSeriesSelector(ts_ns, 'm', min_time = fromUnixTimestamp64Nano(-9223372036854775808), max_time = fromUnixTimestamp64Nano(-9223372036854775808), return_columns = 'id_samples');
SELECT arrayMap(s -> s.2, samples) FROM timeSeriesSelector(ts_ns, 'm', min_time = fromUnixTimestamp64Nano(9223372036854775807), max_time = fromUnixTimestamp64Nano(9223372036854775807), return_columns = 'id_samples');
DROP TABLE ts_uint32;
DROP TABLE ts_ns;
