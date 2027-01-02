-- Tags: no-fasttest, shard
-- no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

SET allow_experimental_time_series_table = 1;
SET distributed_foreground_insert = 1;
SET prefer_localhost_replica = 0;
SET serialize_query_plan = 0;

DROP TABLE IF EXISTS ts_overflow_src, ts_overflow_dist, ts_overflow_ref;
CREATE TABLE ts_overflow_src (samples Array(Tuple(DateTime64(6), Float64))) ENGINE = TimeSeries;
INSERT INTO ts_overflow_src (metric_name, tags, samples) VALUES ('m', {}, [(fromUnixTimestamp64Micro(-140000000), 7)]);

CREATE TABLE ts_overflow_dist (metric_name String, tags Map(String, String), samples Array(Tuple(DateTime, Float64)))
    ENGINE = Distributed(test_shard_localhost, currentDatabase(), ts_overflow_src);
CREATE TABLE ts_overflow_ref (samples Array(Tuple(DateTime, Float64))) ENGINE = TimeSeries;
INSERT INTO ts_overflow_ref (metric_name, tags, samples) SELECT metric_name, tags, samples FROM ts_overflow_dist;

SELECT 'distributed-ignore', count() FROM prometheusQuery(ts_overflow_dist, 'm', 140) SETTINGS date_time_overflow_behavior = 'ignore';
SELECT 'reference-ignore', count() FROM prometheusQuery(ts_overflow_ref, 'm', 140) SETTINGS date_time_overflow_behavior = 'ignore';
SELECT 'distributed-throw', count() FROM prometheusQuery(ts_overflow_dist, 'm', 140) SETTINGS date_time_overflow_behavior = 'throw';
SELECT 'reference-throw', count() FROM prometheusQuery(ts_overflow_ref, 'm', 140) SETTINGS date_time_overflow_behavior = 'throw';
SELECT 'distributed-saturate', count() FROM prometheusQuery(ts_overflow_dist, 'm', 140) SETTINGS date_time_overflow_behavior = 'saturate';
SELECT 'reference-saturate', count() FROM prometheusQuery(ts_overflow_ref, 'm', 140) SETTINGS date_time_overflow_behavior = 'saturate';

DROP TABLE ts_overflow_dist, ts_overflow_ref, ts_overflow_src;
