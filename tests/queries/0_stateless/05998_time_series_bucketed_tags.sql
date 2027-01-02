-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- A table of version 13 stores a row of a time series in the tags table for each time bucket with samples of the series,
-- and filters time series by time with the `bucket` column of that table.
-- The definitions of such tables are covered by the unit test gtest_normalize_time_series_definition.cpp.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;

-- The buckets of one day end at 86400 and 172800 in January 1970, and at 2764800 in February 1970.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('cpu', map('instance', '1'), [(toDateTime64(1000, 3), 1.), (toDateTime64(87400, 3), 2.)]),
    ('cpu', map('instance', '2'), [(toDateTime64(1000, 3), 10.)]);
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('cpu', map('instance', '1'), [(toDateTime64(87460, 3), 3.), (toDateTime64(2700000, 3), 4.)]);
-- A time series with a float sample in one bucket and a histogram sample in another one.
INSERT INTO ts (metric_name, tags, samples, histograms)
SELECT 'mixed', map('instance', '3'), [(toDateTime64(1000, 3), 7.)],
    CAST([(toDateTime64(87400, 3), 11, 6.0, [(0, 11)])],
         'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(index Int32, count Int64))))');

SELECT '-- a row of the tags table per time series and bucket, a partition per month';
-- Parallel replicas are disabled for the queries with `timeSeriesTags`: the initiator sends its argument to the replicas
-- unqualified, so they look the table up in the `default` database, see https://github.com/ClickHouse/ClickHouse/issues/118130.
SELECT metric_name, tags['instance'], toUnixTimestamp(bucket) FROM timeSeriesTags(ts) GROUP BY ALL ORDER BY ALL SETTINGS enable_parallel_replicas = 0;
SELECT DISTINCT partition FROM system.parts WHERE database = currentDatabase() AND table LIKE '.inner\_id.tags.%' AND active ORDER BY partition;

SELECT '-- queries in one bucket, over two months, in a time range without samples';
SELECT tags, value FROM prometheusQuery(ts, 'cpu', time = 87470) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery(ts, 'count_over_time(cpu[31d])', time = 2700010) ORDER BY ALL;
SELECT count() FROM prometheusQuery(ts, 'cpu', time = 500000);

SELECT '-- a bucket with histogram samples only';
SELECT samples, arrayMap(h -> (h.timestamp, h.count_int), histograms) FROM timeSeriesSelector(ts, 'mixed', min_time = 80000, max_time = 90000, return_columns = 'id_samples_histograms');

SELECT '-- reading the table returns a time series once';
SELECT metric_name, tags FROM ts ORDER BY ALL;

DROP TABLE ts;

SELECT '-- buckets of six hours and a partition per day';
CREATE TABLE ts ENGINE = TimeSeries
SETTINGS tags_bucket_step_seconds = 21600, tags_partition_by = 'toYYYYMMDD(toDateTime(bucket, \'UTC\'))', recent_samples_ttl_seconds = 0;
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('cpu', map(), [(toDateTime64(1000, 3), 1.), (toDateTime64(30000, 3), 2.), (toDateTime64(87400, 3), 3.)]);
SELECT toUnixTimestamp(bucket) FROM timeSeriesTags(ts) GROUP BY ALL ORDER BY ALL SETTINGS enable_parallel_replicas = 0;
SELECT DISTINCT partition FROM system.parts WHERE database = currentDatabase() AND table LIKE '.inner\_id.tags.%' AND active ORDER BY partition;

DROP TABLE ts;
