-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- A PromQL query aggregates the samples by the identifier of a time series, and then joins the tags of the time series.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_rows;
DROP TABLE IF EXISTS ts_buckets;
DROP TABLE IF EXISTS ts_same_tags;

-- Version 8 stores one sample per row, version 12 stores buckets of samples.
-- The tags table is a `MergeTree`, so it keeps a row of a time series per insert.
CREATE TABLE ts_rows ENGINE = TimeSeries SETTINGS version = 8, tags_deduplication_cache_size_bytes = 0
TAGS ENGINE = MergeTree ORDER BY (metric_name, id);
CREATE TABLE ts_buckets ENGINE = TimeSeries SETTINGS version = 12, recent_samples_ttl_seconds = 0, tags_deduplication_cache_size_bytes = 0
TAGS ENGINE = MergeTree ORDER BY (metric_name, id);

INSERT INTO ts_rows (metric_name, tags, samples) VALUES
    ('m', {'job': 'a', 'host': 'h1'}, [(100, 1), (130, 4)]),
    ('m', {'job': 'a', 'host': 'h2'}, [(100, 10), (130, 40)]),
    ('m', {'job': 'b', 'host': 'h3'}, [(100, 100), (130, 400)]),
    ('m', {'job': 'b', 'host': 'stopped'}, [(1, 5)]);
INSERT INTO ts_rows (metric_name, tags, samples) VALUES
    ('m', {'job': 'a', 'host': 'h1'}, [(160, 7)]),
    ('m', {'job': 'a', 'host': 'h2'}, [(160, 70)]),
    ('m', {'job': 'b', 'host': 'h3'}, [(160, 700)]);

INSERT INTO ts_buckets (metric_name, tags, samples) VALUES
    ('m', {'job': 'a', 'host': 'h1'}, [(100, 1), (130, 4)]),
    ('m', {'job': 'a', 'host': 'h2'}, [(100, 10), (130, 40)]),
    ('m', {'job': 'b', 'host': 'h3'}, [(100, 100), (130, 400)]),
    ('m', {'job': 'b', 'host': 'stopped'}, [(1, 5)]);
INSERT INTO ts_buckets (metric_name, tags, samples) VALUES
    ('m', {'job': 'a', 'host': 'h1'}, [(160, 7)]),
    ('m', {'job': 'a', 'host': 'h2'}, [(160, 70)]),
    ('m', {'job': 'b', 'host': 'h3'}, [(160, 700)]);

-- Parallel replicas are disabled for the queries with `timeSeriesTags`, see https://github.com/ClickHouse/ClickHouse/issues/118130.
SELECT '-- rows and time series in the tags table';
SELECT count(), uniqExact(id) FROM timeSeriesTags(ts_rows) SETTINGS enable_parallel_replicas = 0;
SELECT count(), uniqExact(id) FROM timeSeriesTags(ts_buckets) SETTINGS enable_parallel_replicas = 0;

SELECT '-- instant selector';
SELECT * FROM prometheusQuery(ts_rows, 'm', time = 170);
SELECT * EXCEPT (histogram) FROM prometheusQuery(ts_buckets, 'm', time = 170);
SELECT '-- range selector';
SELECT tags, samples FROM prometheusQuery(ts_rows, 'm[1m]', time = 160);
SELECT tags, samples FROM prometheusQuery(ts_buckets, 'm[1m]', time = 160);
SELECT '-- function over a range selector';
SELECT tags, samples FROM prometheusQuery(ts_rows, 'increase(m[1m])', start_time = 130, end_time = 160, step = 30);
SELECT tags, samples FROM prometheusQuery(ts_buckets, 'increase(m[1m])', start_time = 130, end_time = 160, step = 30);
SELECT '-- aggregation';
SELECT tags, samples FROM prometheusQuery(ts_rows, 'sum by (job) (m)', start_time = 130, end_time = 160, step = 30);
SELECT tags, samples FROM prometheusQuery(ts_buckets, 'sum by (job) (m)', start_time = 130, end_time = 160, step = 30);
SELECT '-- timestamp()';
SELECT tags, value FROM prometheusQuery(ts_rows, 'timestamp(m{job="a"})', time = 170);
SELECT tags, value FROM prometheusQuery(ts_buckets, 'timestamp(m{job="a"})', time = 170);

DROP TABLE ts_rows;
DROP TABLE ts_buckets;

-- The identifiers are written explicitly.
-- The table name is qualified because an asynchronous insert through a table function resolves an unqualified name in the default database.
CREATE TABLE ts_same_tags ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0 TAGS INNER COLUMNS (id UInt64);
INSERT INTO FUNCTION timeSeriesTags({CLICKHOUSE_DATABASE:Identifier}.ts_same_tags) (id, metric_name, tags, bucket) VALUES
    (1, 'm', {'__name__': 'm', 'job': 'a'}, 86400),
    (2, 'm', {'__name__': 'm', 'job': 'a'}, 86400);
INSERT INTO FUNCTION timeSeriesSamples({CLICKHOUSE_DATABASE:Identifier}.ts_same_tags) (id, samples, bucket, min_time, max_time) VALUES
    (1, [(100, 1), (130, 2)], 3600, 100, 130),
    (2, [(105, 10), (125, 20)], 3600, 105, 125);

SELECT '-- two identifiers with the same tags are two time series';
SELECT tags, value FROM prometheusQuery(ts_same_tags, 'm', time = 130) ORDER BY value;
SELECT tags, samples FROM prometheusQuery(ts_same_tags, 'm[1m]', time = 130) ORDER BY samples;
SELECT tags, value FROM prometheusQuery(ts_same_tags, 'sum(increase(m[1m]))', time = 130);

DROP TABLE ts_same_tags;
