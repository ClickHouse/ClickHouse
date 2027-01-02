-- Tags: no-fasttest, shard
-- no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- A shard with a finer timestamp precision than the `Distributed` table converts its samples to the
-- declared type on read, so a sample just past an evaluation time in shard precision can land on it.
-- The shard selector must not drop it before the conversion.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts_fine, ts_dist_fine, ts_ref_fine, ts_dist_same, ts_dist_u, ts_ref_u;
CREATE TABLE ts_fine (samples Array(Tuple(DateTime64(6), Float64))) ENGINE = TimeSeries;
INSERT INTO ts_fine (metric_name, tags, samples) VALUES
    ('edge', {}, [(fromUnixTimestamp64Micro(100000999), 1), (fromUnixTimestamp64Micro(100001000), 2),
                  (fromUnixTimestamp64Micro(140000999), 3), (fromUnixTimestamp64Micro(140001000), 4)]),
    ('m', {}, [(fromUnixTimestamp64Micro(140000123), 7), (fromUnixTimestamp64Micro(140001500), 9)]),
    ('n', {}, [(fromUnixTimestamp64Micro(-439999500), 11)]),
    ('u', {}, [(fromUnixTimestamp64Micro(140000123), 13)]);
CREATE TABLE ts_dist_fine (metric_name String, tags Map(String, String), samples Array(Tuple(DateTime64(3), Float64)))
    ENGINE = Distributed(test_shard_localhost, currentDatabase(), ts_fine);
CREATE TABLE ts_ref_fine (samples Array(Tuple(DateTime64(3), Float64))) ENGINE = TimeSeries;
INSERT INTO ts_ref_fine (metric_name, tags, samples) SELECT metric_name, tags, samples FROM ts_dist_fine;

SELECT 'distributed', count() FROM prometheusQuery(ts_dist_fine, 'm', time = 140);
SELECT 'reference', count() FROM prometheusQuery(ts_ref_fine, 'm', time = 140);
SELECT value FROM prometheusQuery(ts_dist_fine, 'm', time = 140);
SELECT value FROM prometheusQuery(ts_dist_fine, 'm', time = 141);
SELECT count() FROM prometheusQueryRange(ts_dist_fine, 'm', start_time = 130, end_time = 140, step = 10);

-- A raw range selector keeps exactly (100, 140] after conversion to milliseconds.
-- Check both a microsecond shard and the same data already stored in milliseconds.
CREATE TABLE ts_dist_same AS ts_ref_fine ENGINE = Distributed(test_shard_localhost, currentDatabase(), ts_ref_fine);
SELECT arrayMap(s -> s.2, samples) FROM prometheusQuery(ts_dist_fine, 'edge[40s]', time = 140);
SELECT arrayMap(s -> s.2, samples) FROM prometheusQuery(ts_dist_same, 'edge[40s]', time = 140);

-- The lower edge of the window is negative here, and the conversion of a negative timestamp truncates towards zero.
SELECT 'distributed', count() FROM prometheusQuery(ts_dist_fine, 'n', time = -140);
SELECT 'reference', count() FROM prometheusQuery(ts_ref_fine, 'n', time = -140);
SELECT value FROM prometheusQuery(ts_dist_fine, 'n', time = -140);

-- An unsigned `Distributed` type cannot hold the negative lower bound: it is clipped, not wrapped.
CREATE TABLE ts_dist_u (metric_name String, tags Map(String, String), samples Array(Tuple(DateTime, Float64)))
    ENGINE = Distributed(test_shard_localhost, currentDatabase(), ts_fine);
SELECT 'distributed', count() FROM prometheusQuery(ts_dist_u, 'u', time = 140);
SELECT value FROM prometheusQuery(ts_dist_u, 'u', time = 140);
-- The lower bound is 140.001 at the result precision. The only sample converts to 140.
SELECT count() FROM prometheusQuery(ts_dist_u, 'u[1s]', time = 141);
-- A range entirely below or above what the unsigned type can hold clips to a range that yields no rows, not a wrapped one.
SELECT 'distributed', count() FROM prometheusQuery(ts_dist_u, 'u', time = -140);
SELECT 'distributed', count() FROM prometheusQuery(ts_dist_u, 'u', time = 6400000000);

-- The shard-side casts saturate like the plain Distributed read under any date_time_overflow_behavior,
-- so the negative sample of `n` lands on the epoch even under the default `ignore`.
SELECT 'distributed_default_overflow', value FROM prometheusQuery(ts_dist_u, 'n', time = 140);

-- A saturating conversion moves the sample of `n` from before the epoch to it, so the clipped lower bound must not drop it.
SET date_time_overflow_behavior = 'saturate';
CREATE TABLE ts_ref_u (samples Array(Tuple(DateTime, Float64))) ENGINE = TimeSeries;
INSERT INTO ts_ref_u (metric_name, tags, samples) SELECT metric_name, tags, samples FROM ts_dist_u;
SELECT 'distributed', value FROM prometheusQuery(ts_dist_u, 'n', time = 140);
SELECT 'reference', value FROM prometheusQuery(ts_ref_u, 'n', time = 140);

-- The internal conversion also ignores `throw`, so the distributed read keeps the sample at the epoch.
SET date_time_overflow_behavior = 'throw';
SELECT 'distributed_throw', value FROM prometheusQuery(ts_dist_u, 'n', time = 140);

DROP TABLE ts_fine, ts_dist_fine, ts_ref_fine, ts_dist_same, ts_dist_u, ts_ref_u;
