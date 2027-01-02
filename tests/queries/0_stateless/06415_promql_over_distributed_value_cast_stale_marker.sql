-- Tags: no-fasttest, shard
-- no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- A Distributed table declaring Float32 values over Float64 shards converts the samples to the declared
-- type on read. A stale marker that does not survive the conversion is ordinary NaN data in the declared
-- type, so range selectors and counts must match a TimeSeries table populated from the same source.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts_f64, ts_dist_f32, ts_ref_f32, ts_dist_f64, ts_ref_f64;
CREATE TABLE ts_f64 (samples Array(Tuple(DateTime64(3), Float64))) ENGINE = TimeSeries;
INSERT INTO ts_f64 (metric_name, tags, samples) VALUES
    ('m', {}, [(toDateTime64(139, 3), toFloat64(5)),
               (toDateTime64(140, 3), reinterpretAsFloat64(toUInt64(9218868437227405314)))]);

CREATE TABLE ts_dist_f32 (metric_name String, tags Map(String, String), samples Array(Tuple(DateTime64(3), Float32)))
    ENGINE = Distributed(test_shard_localhost, currentDatabase(), ts_f64);
CREATE TABLE ts_ref_f32 (samples Array(Tuple(DateTime64(3), Float32))) ENGINE = TimeSeries;
INSERT INTO ts_ref_f32 (metric_name, tags, samples) SELECT metric_name, tags, samples FROM ts_dist_f32;

-- The converted marker is ordinary NaN data in the declared type: both counts are 2, and a raw range
-- selector keeps the converted sample, as the reference does.
SELECT 'distributed', value FROM prometheusQuery(ts_dist_f32, 'count_over_time(m[3s])', time = 140);
SELECT 'reference', value FROM prometheusQuery(ts_ref_f32, 'count_over_time(m[3s])', time = 140);
SELECT arrayMap(s -> s.2, samples) FROM prometheusQuery(ts_dist_f32, 'm[3s]', time = 140);
SELECT arrayMap(s -> s.2, samples) FROM prometheusQuery(ts_ref_f32, 'm[3s]', time = 140);

-- Over a Float64 Distributed type the marker survives the conversion and is still filtered, as locally.
CREATE TABLE ts_dist_f64 (metric_name String, tags Map(String, String), samples Array(Tuple(DateTime64(3), Float64)))
    ENGINE = Distributed(test_shard_localhost, currentDatabase(), ts_f64);
CREATE TABLE ts_ref_f64 (samples Array(Tuple(DateTime64(3), Float64))) ENGINE = TimeSeries;
INSERT INTO ts_ref_f64 (metric_name, tags, samples) SELECT metric_name, tags, samples FROM ts_dist_f64;
SELECT 'distributed', value FROM prometheusQuery(ts_dist_f64, 'count_over_time(m[3s])', time = 140);
SELECT 'reference', value FROM prometheusQuery(ts_ref_f64, 'count_over_time(m[3s])', time = 140);
SELECT arrayMap(s -> s.2, samples) FROM prometheusQuery(ts_dist_f64, 'm[3s]', time = 140);
SELECT arrayMap(s -> s.2, samples) FROM prometheusQuery(ts_ref_f64, 'm[3s]', time = 140);

DROP TABLE ts_f64, ts_dist_f32, ts_ref_f32, ts_dist_f64, ts_ref_f64;